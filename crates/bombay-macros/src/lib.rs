//! The `#[bombay::actor]` projection from an ordinary `impl` to a Bombay actor.

use proc_macro::TokenStream;
use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::quote;
use syn::ext::IdentExt;
use syn::parse::{Parse, ParseStream};
use syn::{
    Attribute, Error, FnArg, GenericArgument, Ident, ImplItem, ImplItemFn, ItemImpl, LitStr, Pat,
    PathArguments, ReceiverKind, Result, ReturnType, Safety, Token, Type, Visibility, braced,
    parse_macro_input, parse_quote,
};

fn crate_path(found: FoundCrate) -> TokenStream2 {
    match found {
        FoundCrate::Itself => quote!(crate),
        FoundCrate::Name(name) => {
            let name = if name == "bombay_rs" {
                "bombay".to_owned()
            } else {
                name
            };
            let name = syn::Ident::new(&name, Span::call_site());
            quote!(::#name)
        }
    }
}

fn bombay_crate() -> syn::Result<TokenStream2> {
    let package = std::env::var("CARGO_PKG_NAME");
    if package.as_deref() == Ok("bombay-rs") {
        // The existing self alias also resolves in rustdoc's external crate.
        return Ok(quote!(::bombay));
    }
    match crate_name("bombay-rs") {
        Ok(found) => Ok(crate_path(found)),
        // The standalone layer checks alias their own crate as bombay.
        Err(_) if matches!(package.as_deref(), Ok("bombay-runtime" | "bombay-remote")) => {
            Ok(quote!(::bombay))
        }
        Err(error) => Err(Error::new(
            Span::call_site(),
            format!("could not resolve the `bombay-rs` facade crate: {error}"),
        )),
    }
}

struct ActorArgs {
    message: Option<Type>,
    forwarded: Vec<TokenStream2>,
    remote: Option<RemoteArg>,
}

/// `remote` or `remote = "protocol"`: peers on the mesh may call the actor.
struct RemoteArg {
    key: Ident,
    protocol: Option<LitStr>,
}

impl ActorArgs {
    const fn is_empty(&self) -> bool {
        self.message.is_none() && self.forwarded.is_empty()
    }
}

impl Parse for ActorArgs {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        let mut message = None;
        let mut forwarded = Vec::new();
        let mut remote = None;
        let mut keys = std::collections::BTreeSet::new();

        while !input.is_empty() {
            let key: Ident = input.parse()?;
            let key_name = key.to_string();
            if !keys.insert(key_name.clone()) {
                return Err(Error::new_spanned(key, "duplicate actor argument"));
            }
            if key_name == "remote" {
                let protocol = if input.peek(Token![=]) {
                    input.parse::<Token![=]>()?;
                    Some(input.parse()?)
                } else {
                    None
                };
                remote = Some(RemoteArg { key, protocol });
                if input.peek(Token![,]) {
                    input.parse::<Token![,]>()?;
                } else if !input.is_empty() {
                    return Err(input.error("expected `,` between actor arguments"));
                }
                continue;
            }
            input.parse::<Token![=]>()?;

            match key_name.as_str() {
                "message" => message = Some(input.parse()?),
                "error" => {
                    let ty: Type = input.parse()?;
                    forwarded.push(quote!(error = #ty));
                }
                "sends" => {
                    let visibility: Visibility = input.parse()?;
                    if input.peek(syn::token::Brace) {
                        let content;
                        braced!(content in input);
                        let fields: TokenStream2 = content.parse()?;
                        forwarded.push(quote!(sends = #visibility { #fields }));
                    } else {
                        if !matches!(visibility, Visibility::Inherited) {
                            return Err(input.error("send-product visibility requires named lanes"));
                        }
                        let ty: Type = input.parse()?;
                        forwarded.push(quote!(sends = #ty));
                    }
                }
                "births" => {
                    if input.peek(syn::token::Brace) {
                        let content;
                        braced!(content in input);
                        let fields: TokenStream2 = content.parse()?;
                        forwarded.push(quote!(births = { #fields }));
                    } else {
                        let ty: Type = input.parse()?;
                        forwarded.push(quote!(births = #ty));
                    }
                }
                "creation_settlements" => {
                    let disposition: Ident = input.parse()?;
                    forwarded.push(quote!(creation_settlements = #disposition));
                }
                "addr" => {
                    return Err(Error::new_spanned(
                        key,
                        "Bombay infers the actor address; remove `addr`",
                    ));
                }
                _ => return Err(Error::new_spanned(key, "unknown actor argument")),
            }

            if input.peek(Token![,]) {
                input.parse::<Token![,]>()?;
            } else if !input.is_empty() {
                return Err(input.error("expected `,` between actor arguments"));
            }
        }

        Ok(Self {
            message,
            forwarded,
            remote,
        })
    }
}

fn typed_argument(argument: &FnArg, message: &str) -> Result<Type> {
    let FnArg::Typed(argument) = argument else {
        return Err(Error::new_spanned(argument, message));
    };
    Ok((*argument.ty).clone())
}

/// Turn an ordinary `impl` into a Bombay actor.
///
/// An `impl` of plain `&self` and `&mut self` methods becomes an actor whose
/// messages are calls to those methods. The methods stay untouched, so tests
/// call them directly. The macro adds the call type, the `MethodCalls` and
/// `RegisteredActor` implementations, and a client with one `async` method
/// per actor method returning `Result<Output, LocalCallError>`.
///
/// An `impl` that defines `receive` (or names an uninhabited `message`) is a
/// raw behavior instead: the facade infers the message and optional sender
/// types from `receive`, supplies Bombay's `MailAddr` for a sender-free fold,
/// and delegates all protocol, effect, birth, error, and transition
/// semantics to the `#[behavior]` macro.
#[proc_macro_attribute]
pub fn actor(arguments: TokenStream, item: TokenStream) -> TokenStream {
    let arguments = parse_macro_input!(arguments as ActorArgs);
    let implementation = parse_macro_input!(item as ItemImpl);
    expand_actor(arguments, implementation)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

fn expand_actor(arguments: ActorArgs, mut implementation: ItemImpl) -> Result<TokenStream2> {
    if implementation.trait_.is_some() {
        return Err(Error::new_spanned(
            &implementation,
            "#[actor] applies to an inherent impl",
        ));
    }

    let bombay = bombay_crate()?;
    let defines_receive = implementation
        .items
        .iter()
        .any(|item| matches!(item, ImplItem::Fn(method) if method.sig.ident == "receive"));
    if !defines_receive && arguments.is_empty() {
        return expand_method_calls(&mut implementation, arguments.remote.as_ref(), &bombay);
    }
    if let Some(remote) = &arguments.remote {
        return Err(Error::new_spanned(
            &remote.key,
            "`remote` applies to a method actor; remove `receive` and the other actor arguments",
        ));
    }
    reject_bombay_attrs(
        &implementation.items,
        "`#[bombay(...)]` attributes apply only to `&self` or `&mut self` methods of a `#[bombay::actor(remote)]` impl",
    )?;
    let (addr, message) = actor_signature(&arguments, &mut implementation, &bombay)?;
    allow_structural_init_lints(&mut implementation);
    let forwarded = arguments.forwarded;

    Ok(quote! {
        #[#bombay::behavior::behavior(
            addr = #addr,
            message = #message
            #(, #forwarded)*
        )]
        #implementation
    })
}

/// Inserted first so a user `#[expect]` on the same method keeps precedence.
fn allow_structural_init_lints(implementation: &mut ItemImpl) {
    for item in &mut implementation.items {
        if let ImplItem::Fn(init) = item
            && init.sig.ident == "init"
        {
            init.attrs.insert(
                0,
                parse_quote! {
                    #[allow(
                        clippy::unnecessary_wraps,
                        clippy::unused_self,
                        reason = "Behavior initialization requires self and a fallible fold signature"
                    )]
                },
            );
        }
    }
}

fn actor_signature(
    arguments: &ActorArgs,
    implementation: &mut ItemImpl,
    bombay: &TokenStream2,
) -> Result<(Type, Type)> {
    let receive_index = implementation
        .items
        .iter()
        .position(|item| matches!(item, ImplItem::Fn(method) if method.sig.ident == "receive"));

    if let Some(index) = receive_index {
        if arguments.message.is_some() {
            return Err(Error::new_spanned(
                &implementation.items[index],
                "`message` is inferred from `receive`; remove the actor argument",
            ));
        }
        let ImplItem::Fn(receive) = &mut implementation.items[index] else {
            unreachable!("the receive item was selected as a function");
        };
        let input_count = receive.sig.inputs.len();
        if input_count != 2 && input_count != 3 {
            return Err(Error::new_spanned(
                &receive.sig,
                "receive must accept &mut self and message, with an optional sender",
            ));
        }
        let message = match receive.sig.inputs.last() {
            Some(argument) => typed_argument(argument, "message requires an explicit type")?,
            None => unreachable!("the receive arity was validated"),
        };
        let addr = if input_count == 2 {
            receive
                .sig
                .inputs
                .insert(1, parse_quote!(_: #bombay::MailAddr));
            parse_quote!(#bombay::MailAddr)
        } else {
            match receive.sig.inputs.iter().nth(1) {
                Some(argument) => {
                    typed_argument(argument, "sender requires an explicit address type")?
                }
                None => unreachable!("the receive arity was validated"),
            }
        };
        receive.attrs.push(parse_quote! {
            #[allow(
                clippy::needless_pass_by_value,
                clippy::unnecessary_wraps,
                clippy::unused_self,
                reason = "Behavior requires an owned message, mutable receiver, and fallible fold signature"
            )]
        });
        Ok((addr, message))
    } else {
        let Some(message) = arguments.message.clone() else {
            return Err(Error::new_spanned(
                &implementation.self_ty,
                "#[actor] requires `receive` or an explicit uninhabited `message`",
            ));
        };
        let addr: Type = parse_quote!(#bombay::MailAddr);
        implementation.items.push(parse_quote! {
            #[allow(
                clippy::needless_pass_by_value,
                clippy::unnecessary_wraps,
                clippy::unused_self,
                reason = "an explicitly uninhabited protocol has one impossible fold"
            )]
            fn receive(
                &mut self,
                _: #addr,
                message: #message,
            ) -> #bombay::behavior::BehaviorActed<Self> {
                match message {}
            }
        });
        Ok((addr, message))
    }
}

/// Native operation permission declared for one remote actor method.
#[derive(Clone, Copy)]
enum MethodPermission {
    Send,
    Stop,
    Administer,
}

impl MethodPermission {
    fn tokens(self, bombay: &TokenStream2) -> TokenStream2 {
        match self {
            Self::Send => quote!(#bombay::ports::identity::OperationPermission::Send),
            Self::Stop => quote!(#bombay::ports::identity::OperationPermission::Stop),
            Self::Administer => quote!(#bombay::ports::identity::OperationPermission::Administer),
        }
    }
}

fn item_attrs(item: &ImplItem) -> Option<&[Attribute]> {
    match item {
        ImplItem::Const(item) => Some(&item.attrs),
        ImplItem::Fn(item) => Some(&item.attrs),
        ImplItem::Type(item) => Some(&item.attrs),
        ImplItem::Macro(item) => Some(&item.attrs),
        _ => None,
    }
}

fn reject_bombay_attrs(items: &[ImplItem], message: &str) -> Result<()> {
    for item in items {
        if let Some(attrs) = item_attrs(item)
            && let Some(attr) = attrs.iter().find(|attr| attr.path().is_ident("bombay"))
        {
            return Err(Error::new_spanned(attr, message));
        }
    }
    Ok(())
}

fn parse_method_permission_attr(attr: &Attribute) -> Result<MethodPermission> {
    let mut parsed = None;
    attr.parse_nested_meta(|meta| {
        if !meta.path.is_ident("permission") {
            return Err(meta.error(
                "unknown `#[bombay(...)]` attribute; expected `permission = \"send\" | \"stop\" | \"administer\"`",
            ));
        }
        if parsed.is_some() {
            return Err(meta.error("duplicate `permission` entry in `#[bombay(...)]`"));
        }
        let value = meta.value()?;
        let literal: LitStr = value.parse()?;
        let permission = match literal.value().as_str() {
            "send" => MethodPermission::Send,
            "stop" => MethodPermission::Stop,
            "administer" => MethodPermission::Administer,
            _ => {
                return Err(Error::new_spanned(
                    literal,
                    "unknown operation permission; expected `\"send\"`, `\"stop\"`, or `\"administer\"`",
                ));
            }
        };
        parsed = Some(permission);
        Ok(())
    })?;
    parsed.ok_or_else(|| {
        Error::new_spanned(
            attr,
            "empty `#[bombay(...)]` attribute; expected `permission = \"send\" | \"stop\" | \"administer\"`",
        )
    })
}

fn extract_method_permissions(
    items: &mut [ImplItem],
    remote: bool,
) -> Result<Vec<MethodPermission>> {
    let mut permissions = Vec::new();
    for item in items {
        let ImplItem::Fn(method) = item else {
            if let Some(attrs) = item_attrs(item)
                && let Some(attr) = attrs.iter().find(|attr| attr.path().is_ident("bombay"))
            {
                return Err(Error::new_spanned(
                    attr,
                    "`#[bombay(permission = ...)]` applies only to `&self` or `&mut self` methods of a `#[bombay::actor(remote)]` impl",
                ));
            }
            continue;
        };
        let is_call = method
            .sig
            .receiver()
            .is_some_and(|receiver| matches!(receiver.kind, ReceiverKind::Reference(..)));
        if !remote {
            if let Some(attr) = method
                .attrs
                .iter()
                .find(|attr| attr.path().is_ident("bombay"))
            {
                return Err(Error::new_spanned(
                    attr,
                    "`#[bombay(permission = ...)]` requires `#[bombay::actor(remote)]`",
                ));
            }
            if is_call {
                permissions.push(MethodPermission::Send);
            }
            continue;
        }
        if !is_call {
            if let Some(attr) = method
                .attrs
                .iter()
                .find(|attr| attr.path().is_ident("bombay"))
            {
                return Err(Error::new_spanned(
                    attr,
                    "`#[bombay(permission = ...)]` applies only to `&self` or `&mut self` methods of a `#[bombay::actor(remote)]` impl",
                ));
            }
            continue;
        }
        let mut declared = None;
        for attr in &method.attrs {
            if !attr.path().is_ident("bombay") {
                continue;
            }
            let permission = parse_method_permission_attr(attr)?;
            if declared.is_some() {
                return Err(Error::new_spanned(
                    attr,
                    "duplicate `#[bombay(permission = ...)]` attribute on this method",
                ));
            }
            declared = Some(permission);
        }
        method.attrs.retain(|attr| !attr.path().is_ident("bombay"));
        permissions.push(declared.unwrap_or(MethodPermission::Send));
    }
    Ok(permissions)
}

/// One `&self` or `&mut self` method projected into a call.
struct CallMethod<'a> {
    method: &'a ImplItemFn,
    /// The `#[cfg]` attributes that gate the method and everything generated
    /// for it.
    conditions: Vec<&'a Attribute>,
    arguments: Vec<&'a Ident>,
    argument_types: Vec<Type>,
    output: Type,
    permission: MethodPermission,
}

const NOT_OWNED: &str = "actor call arguments and return values must be owned concrete types";

/// The trait through which `ActorRef` already answers a method named `name`
/// before its `Deref` reaches the client.
fn shadowing_trait(name: &Ident) -> Option<&'static str> {
    match name.to_string().as_str() {
        "clone" | "clone_from" => Some("Clone"),
        "clone_into" | "to_owned" => Some("ToOwned"),
        "into" => Some("Into"),
        "try_into" => Some("TryInto"),
        _ => None,
    }
}

/// Refuse a type a call cannot carry: a borrow, an opaque `impl Trait`, or
/// a lifetime other than `'static`.
fn owned(ty: &Type) -> Result<()> {
    match ty {
        Type::Reference(reference) => match &reference.lifetime {
            Some(lifetime) if lifetime.ident == "static" => owned(&reference.elem),
            Some(_) | None => Err(Error::new_spanned(ty, NOT_OWNED)),
        },
        Type::ImplTrait(_) => Err(Error::new_spanned(ty, NOT_OWNED)),
        Type::Array(array) => owned(&array.elem),
        Type::Slice(slice) => owned(&slice.elem),
        Type::Group(group) => owned(&group.elem),
        Type::Paren(paren) => owned(&paren.elem),
        Type::Ptr(pointer) => owned(&pointer.elem),
        Type::Tuple(tuple) => tuple.elems.iter().try_for_each(owned),
        Type::Path(path) => {
            if let Some(qualified) = &path.qself {
                owned(&qualified.ty)?;
            }
            path.path
                .segments
                .iter()
                .try_for_each(|segment| owned_arguments(&segment.arguments))
        }
        _ => Ok(()),
    }
}

fn owned_arguments(arguments: &PathArguments) -> Result<()> {
    let PathArguments::AngleBracketed(generic) = arguments else {
        return Ok(());
    };
    generic.args.iter().try_for_each(|argument| match argument {
        GenericArgument::Lifetime(lifetime) if lifetime.ident != "static" => {
            Err(Error::new_spanned(lifetime, NOT_OWNED))
        }
        GenericArgument::Type(ty) => owned(ty),
        GenericArgument::AssocType(associated) => owned(&associated.ty),
        _ => Ok(()),
    })
}

/// Name the actor wherever `ty` says `Self`: the generated call and client
/// are types of their own.
fn without_self(ty: &Type, actor: &Type) -> Type {
    match ty {
        Type::Path(path) if path.qself.is_none() && path.path.is_ident("Self") => actor.clone(),
        Type::Path(path) => {
            let mut path = path.clone();
            if let Some(qualified) = &mut path.qself {
                *qualified.ty = without_self(&qualified.ty, actor);
            }
            for segment in &mut path.path.segments {
                if let PathArguments::AngleBracketed(generic) = &mut segment.arguments {
                    for argument in &mut generic.args {
                        match argument {
                            GenericArgument::Type(inner) => *inner = without_self(inner, actor),
                            GenericArgument::AssocType(associated) => {
                                associated.ty = without_self(&associated.ty, actor);
                            }
                            _ => {}
                        }
                    }
                }
            }
            Type::Path(path)
        }
        Type::Array(array) => {
            let mut array = array.clone();
            *array.elem = without_self(&array.elem, actor);
            Type::Array(array)
        }
        Type::Group(group) => without_self(&group.elem, actor),
        Type::Paren(paren) => without_self(&paren.elem, actor),
        Type::Tuple(tuple) => {
            let mut tuple = tuple.clone();
            for element in &mut tuple.elems {
                *element = without_self(element, actor);
            }
            Type::Tuple(tuple)
        }
        _ => ty.clone(),
    }
}

fn call_method<'a>(
    method: &'a ImplItemFn,
    actor: &Type,
    permission: MethodPermission,
) -> Result<Option<CallMethod<'a>>> {
    let signature = &method.sig;
    let Some(receiver) = signature.receiver() else {
        return Ok(None);
    };
    if !matches!(receiver.kind, ReceiverKind::Reference(..)) {
        return Ok(None);
    }
    if let Some(asyncness) = &signature.asyncness {
        return Err(Error::new_spanned(
            asyncness,
            "an actor method is a synchronous state transition; remove `async`",
        ));
    }
    if let Safety::Unsafe(unsafety) = &signature.safety {
        return Err(Error::new_spanned(
            unsafety,
            "an actor method is called from a message and cannot be `unsafe`",
        ));
    }
    if !signature.generics.params.is_empty() {
        return Err(Error::new_spanned(
            &signature.generics,
            "an actor method cannot be generic: its call is one concrete message",
        ));
    }
    if let Some(shadowing) = shadowing_trait(&signature.ident) {
        return Err(Error::new_spanned(
            &signature.ident,
            format!(
                "`ActorRef` implements `{shadowing}`, which would shadow an actor method named `{}`; rename this method",
                signature.ident
            ),
        ));
    }
    let mut arguments = Vec::new();
    let mut argument_types = Vec::new();
    for input in signature.inputs.iter().skip(1) {
        let FnArg::Typed(argument) = input else {
            return Err(Error::new_spanned(input, "unexpected second receiver"));
        };
        let Pat::Ident(name) = &*argument.pat else {
            return Err(Error::new_spanned(
                &argument.pat,
                "name each actor method argument with a plain identifier",
            ));
        };
        if name.by_ref.is_some() || name.subpat.is_some() {
            return Err(Error::new_spanned(
                name,
                "name each actor method argument with a plain identifier",
            ));
        }
        owned(&argument.ty)?;
        arguments.push(&name.ident);
        argument_types.push(without_self(&argument.ty, actor));
    }
    let output = match &signature.output {
        ReturnType::Default => parse_quote!(()),
        ReturnType::Type(_, output) => {
            owned(output)?;
            without_self(output, actor)
        }
    };
    Ok(Some(CallMethod {
        method,
        conditions: method
            .attrs
            .iter()
            .filter(|attribute| attribute.path().is_ident("cfg"))
            .collect(),
        arguments,
        argument_types,
        output,
        permission,
    }))
}

fn documentation(attributes: &[Attribute]) -> impl Iterator<Item = &Attribute> {
    attributes
        .iter()
        .filter(|attribute| attribute.path().is_ident("doc"))
}

/// One hygienic binding per call argument, so no argument name can collide
/// with the generated reply token.
fn positions(call: &CallMethod<'_>) -> Vec<Ident> {
    (0..call.arguments.len())
        .map(|index| Ident::new(&format!("__bombay_arg_{index}"), Span::mixed_site()))
        .collect()
}

/// Project every `&self` / `&mut self` method into one call, leaving the
/// authored `impl` untouched (except stripping consumed `#[bombay(...)]` attrs).
fn expand_method_calls(
    implementation: &mut ItemImpl,
    remote: Option<&RemoteArg>,
    bombay: &TokenStream2,
) -> Result<TokenStream2> {
    if !implementation.generics.params.is_empty() {
        return Err(Error::new_spanned(
            &implementation.generics,
            "a method-call actor cannot be generic; write `receive` for a generic actor",
        ));
    }
    let permissions = extract_method_permissions(&mut implementation.items, remote.is_some())?;
    let actor = &implementation.self_ty;
    let mut permissions = permissions.into_iter();
    let calls = implementation
        .items
        .iter()
        .filter_map(|item| match item {
            ImplItem::Fn(method) => {
                let is_call = method
                    .sig
                    .receiver()
                    .is_some_and(|receiver| matches!(receiver.kind, ReceiverKind::Reference(..)));
                if !is_call {
                    return None;
                }
                let permission = permissions.next().unwrap_or(MethodPermission::Send);
                call_method(method, actor, permission).transpose()
            }
            _ => None,
        })
        .collect::<Result<Vec<_>>>()?;
    if calls.is_empty() {
        return Err(Error::new_spanned(
            actor,
            "#[actor] requires a `&self` or `&mut self` method, a `receive` fold, or an explicit uninhabited `message`",
        ));
    }
    let reply = Ident::new("__bombay_reply_token", Span::mixed_site());
    let call_type = call_type(&calls, actor, bombay, &reply);
    let client = client(&calls, actor, bombay, &reply);
    let remote = remote
        .map(|remote| remote_actor(&calls, actor, remote, bombay))
        .transpose()?;

    Ok(quote! {
        #implementation

        const _: () = {
            #call_type
            #client
            #remote

            impl #bombay::RegisteredActor for #actor {
                type Behavior = #bombay::prelude::StopOnShutdown<#bombay::MethodActor<#actor>>;
                type Client = Client;

                fn into_behavior(self) -> Self::Behavior {
                    #bombay::prelude::StopOnShutdown::new(#bombay::MethodActor::new(self))
                }

                fn settle_unread(
                    unread: &mut ::std::vec::Vec<
                        #bombay::behavior::User<#bombay::MailAddr, #bombay::MessageOf<Self>>,
                    >,
                ) {
                    for unread in unread.iter_mut() {
                        <#actor as #bombay::MethodCalls>::settle_unread(&mut unread.message);
                    }
                }
            }
        };
    })
}

/// The call enum and the `MethodCalls` dispatch that runs each method.
fn call_type(
    calls: &[CallMethod<'_>],
    actor: &Type,
    bombay: &TokenStream2,
    reply: &Ident,
) -> TokenStream2 {
    let variants = calls.iter().map(|call| {
        let name = &call.method.sig.ident;
        let conditions = &call.conditions;
        let argument_types = &call.argument_types;
        let output = &call.output;
        quote! {
            #(#conditions)*
            #name(#(#argument_types,)* #bombay::CallReply<#output>)
        }
    });
    let answers = calls.iter().map(|call| {
        let name = &call.method.sig.ident;
        let conditions = &call.conditions;
        let positions = positions(call);
        quote! {
            #(#conditions)*
            Call::#name(#(#positions,)* #reply) => {
                #reply.respond(<#actor>::#name(self #(, #positions)*))
            }
        }
    });
    let unread = calls.iter().map(|call| {
        let name = &call.method.sig.ident;
        let conditions = &call.conditions;
        quote! {
            #(#conditions)*
            Call::#name(.., #reply) => #reply.settle_unread(),
        }
    });
    quote! {
        #[doc(hidden)]
        #[allow(
            missing_docs,
            non_camel_case_types,
            reason = "one generated call per actor method, named after it"
        )]
        pub enum Call {
            #(#variants,)*
        }

        impl #bombay::MethodCalls for #actor {
            type Call = Call;

            fn answer(&mut self, call: Call) -> #bombay::Answer {
                match call {
                    #(#answers)*
                }
            }

            fn settle_unread(call: &mut Call) {
                match call {
                    #(#unread)*
                }
            }
        }
    }
}

/// The client whose methods mirror the actor's own.
fn client(
    calls: &[CallMethod<'_>],
    actor: &Type,
    bombay: &TokenStream2,
    reply: &Ident,
) -> TokenStream2 {
    let methods = calls.iter().map(|call| {
        let name = &call.method.sig.ident;
        let visibility = &call.method.vis;
        let conditions = &call.conditions;
        let documentation = documentation(&call.method.attrs);
        let arguments = &call.arguments;
        let argument_types = &call.argument_types;
        let output = &call.output;
        quote! {
            #(#conditions)*
            #(#documentation)*
            ///
            /// # Errors
            /// Returns the `LocalCallError` when the call was not delivered,
            /// was left unread, or the actor ended it without answering.
            #[allow(dead_code, reason = "the client mirrors every actor method")]
            #visibility async fn #name(
                &self
                #(, #arguments: #argument_types)*
            ) -> ::core::result::Result<#output, #bombay::LocalCallError> {
                self.local
                    .call_method(move |#reply| Call::#name(#(#arguments,)* #reply))
                    .await
            }
        }
    });
    quote! {
        #[doc(hidden)]
        #[allow(missing_docs, reason = "generated client reached through `ActorRef`")]
        pub struct Client {
            local: #bombay::LocalClient<#actor>,
        }

        impl ::core::clone::Clone for Client {
            fn clone(&self) -> Self {
                Self {
                    local: ::core::clone::Clone::clone(&self.local),
                }
            }
        }

        impl ::core::convert::From<#bombay::LocalClient<#actor>> for Client {
            fn from(local: #bombay::LocalClient<#actor>) -> Self {
                Self { local }
            }
        }

        impl ::core::convert::AsRef<#bombay::LocalClient<#actor>> for Client {
            fn as_ref(&self) -> &#bombay::LocalClient<#actor> {
                &self.local
            }
        }

        impl Client {
            #(#methods)*
        }
    }
}

/// The most bytes a protocol or method name may carry on the wire.
const MAX_WIRE_NAME_BYTES: usize = 256;

/// Whether `name` is one routable wire name: non-empty, at most
/// [`MAX_WIRE_NAME_BYTES`], ASCII letters, digits, `_`, `-` or `.`, and not
/// the traversal segments `.` or `..`.
fn routable(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_WIRE_NAME_BYTES
        && !matches!(name, "." | "..")
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

/// The name a method is called by on the wire: its identifier without `r#`.
fn wire_name(call: &CallMethod<'_>) -> String {
    call.method.sig.ident.unraw().to_string()
}

/// The protocol name a remote actor is addressed by: the explicit name or the
/// actor type's own name. It is one key-expression chunk.
fn protocol_name(actor: &Type, remote: &RemoteArg) -> Result<LitStr> {
    let protocol = match (&remote.protocol, actor) {
        (Some(protocol), _) => protocol.clone(),
        (None, Type::Path(path)) => match path.path.segments.last() {
            Some(segment) => LitStr::new(&segment.ident.unraw().to_string(), segment.ident.span()),
            None => {
                return Err(Error::new_spanned(
                    actor,
                    "name the remote protocol: `remote = \"name\"`",
                ));
            }
        },
        (None, _) => {
            return Err(Error::new_spanned(
                actor,
                "name the remote protocol: `remote = \"name\"`",
            ));
        }
    };
    if !routable(&protocol.value()) {
        return Err(Error::new_spanned(
            &protocol,
            "a remote protocol name is 1 to 256 ASCII letters, digits, `_`, `-` or `.`, and not `.` or `..`",
        ));
    }
    Ok(protocol)
}

/// The typed client `RemoteRef` dereferences to, one method per actor method.
fn remote_client(
    calls: &[CallMethod<'_>],
    bombay: &TokenStream2,
    identity: &Ident,
    caller: &Ident,
) -> TokenStream2 {
    let methods = calls.iter().map(|call| {
        let name = &call.method.sig.ident;
        let method = wire_name(call);
        let visibility = &call.method.vis;
        let conditions = &call.conditions;
        let documentation = documentation(&call.method.attrs);
        let arguments = &call.arguments;
        let argument_types = &call.argument_types;
        let output = &call.output;
        let permission = call.permission.tokens(bombay);
        quote! {
            #(#conditions)*
            #(#documentation)*
            ///
            /// # Errors
            /// Returns `Protection`, `Refused` or `Denied` when the call
            /// provably did not run, and `Uncertain` when it may have run.
            #[allow(dead_code, reason = "the remote client mirrors every actor method")]
            #visibility async fn #name(
                &self
                #(, #arguments: #argument_types)*
            ) -> ::core::result::Result<
                #output,
                #bombay::remote::RemoteCallError<
                    <#identity as #bombay::remote::MeshIdentity>::Error,
                >,
            > {
                self.#caller
                    .call_with_permission(#method, #permission, (#(#arguments,)*))
                    .await
            }
        }
    });
    quote! {
        #[doc(hidden)]
        #[allow(missing_docs, reason = "generated remote client reached through `RemoteRef`")]
        pub struct RemoteClient<#identity: #bombay::remote::MeshIdentity> {
            #caller: #bombay::remote::RemoteCaller<#identity>,
        }

        impl<#identity: #bombay::remote::MeshIdentity> ::core::clone::Clone
            for RemoteClient<#identity>
        {
            fn clone(&self) -> Self {
                Self {
                    #caller: ::core::clone::Clone::clone(&self.#caller),
                }
            }
        }

        impl<#identity: #bombay::remote::MeshIdentity>
            ::core::convert::From<#bombay::remote::RemoteCaller<#identity>>
            for RemoteClient<#identity>
        {
            fn from(#caller: #bombay::remote::RemoteCaller<#identity>) -> Self {
                Self { #caller }
            }
        }

        impl<#identity: #bombay::remote::MeshIdentity> RemoteClient<#identity> {
            #(#methods)*
        }
    }
}

/// `RemoteActor`: the dispatch of verified calls and the typed remote client.
fn remote_actor(
    calls: &[CallMethod<'_>],
    actor: &Type,
    remote: &RemoteArg,
    bombay: &TokenStream2,
) -> Result<TokenStream2> {
    if let Some((call, shadowed)) = calls.iter().find_map(|call| {
        let name = wire_name(call);
        matches!(name.as_str(), "with_timeout" | "via").then_some((call, name))
    }) {
        return Err(Error::new_spanned(
            &call.method.sig.ident,
            format!(
                "`RemoteRef` has its own `{shadowed}`, which would shadow this remote actor method; rename this method"
            ),
        ));
    }
    // A private helper beside public methods would be callable by every peer
    // while it looks private; one visibility per impl makes the exposure plain.
    if calls
        .iter()
        .any(|call| matches!(call.method.vis, Visibility::Public(_)))
        && let Some(call) = calls
            .iter()
            .find(|call| !matches!(call.method.vis, Visibility::Public(_)))
    {
        return Err(Error::new_spanned(
            &call.method.sig.ident,
            "every method in a `#[bombay::actor(remote)]` impl is callable by peers on the mesh; move private helper methods to a separate `impl` block",
        ));
    }
    if let Some(call) = calls.iter().find(|call| !routable(&wire_name(call))) {
        return Err(Error::new_spanned(
            &call.method.sig.ident,
            "a remote method name is 1 to 256 ASCII letters, digits or `_`",
        ));
    }
    let protocol = protocol_name(actor, remote)?;
    let identity = Ident::new("__BombayMeshIdentity", Span::mixed_site());
    let caller = Ident::new("__bombay_caller", Span::mixed_site());
    let dispatched = calls.iter().map(|call| {
        let name = &call.method.sig.ident;
        let method = wire_name(call);
        let conditions = &call.conditions;
        let positions = positions(call);
        let argument_types = &call.argument_types;
        quote! {
            #(#conditions)*
            #method => {
                let (#(#positions,)*) = call
                    .arguments::<(#(#argument_types,)*)>()
                    .map_err(#bombay::remote::DispatchError::Arguments)?;
                let output = Client::#name(::core::ops::Deref::deref(actor) #(, #positions)*).await?;
                #bombay::remote::CallOutput::encode(&output)
                    .map_err(#bombay::remote::DispatchError::Output)
            }
        }
    });
    let permissions = calls.iter().map(|call| {
        let method = wire_name(call);
        let conditions = &call.conditions;
        let permission = call.permission.tokens(bombay);
        quote! {
            #(#conditions)*
            #method => ::core::option::Option::Some(#permission),
        }
    });
    let client = remote_client(calls, bombay, &identity, &caller);
    Ok(quote! {
        #client

        impl #bombay::remote::RemoteActor for #actor {
            const PROTOCOL: &'static str = #protocol;
            type RemoteClient<#identity: #bombay::remote::MeshIdentity> = RemoteClient<#identity>;

            fn operation_permission(
                method: &str,
            ) -> ::core::option::Option<#bombay::ports::identity::OperationPermission> {
                match method {
                    #(#permissions)*
                    _ => ::core::option::Option::None,
                }
            }

            async fn dispatch(
                actor: &#bombay::ActorRef<Self>,
                call: #bombay::remote::InboundCall,
            ) -> ::core::result::Result<
                #bombay::remote::CallOutput,
                #bombay::remote::DispatchError,
            > {
                match call.method() {
                    #(#dispatched)*
                    other => ::core::result::Result::Err(
                        #bombay::remote::DispatchError::UnknownMethod(::core::convert::From::from(other)),
                    ),
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_facade_library_name_and_explicit_rename_are_distinct() {
        assert_eq!(
            crate_path(FoundCrate::Name("bombay_rs".to_owned())).to_string(),
            ":: bombay"
        );
        assert_eq!(
            crate_path(FoundCrate::Name("actor_runtime".to_owned())).to_string(),
            ":: actor_runtime"
        );
    }
}
