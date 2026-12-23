//! Method-actor call extraction, parameter attribute validation, and local client codegen (`B2`, `B3`, `B4`).

use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::quote;
use syn::{
    Attribute, Error, FnArg, GenericArgument, Ident, ImplItem, ImplItemFn, Pat, PathArguments,
    ReceiverKind, Result, ReturnType, Safety, Type, parse_quote,
};

/// Native operation permission declared for one remote actor method.
#[derive(Clone, Copy)]
pub(crate) enum MethodPermission {
    Send,
    Stop,
    Administer,
}

impl MethodPermission {
    pub(crate) fn tokens(self, bombay: &TokenStream2) -> TokenStream2 {
        match self {
            Self::Send => quote!(#bombay::ports::identity::OperationPermission::Send),
            Self::Stop => quote!(#bombay::ports::identity::OperationPermission::Stop),
            Self::Administer => quote!(#bombay::ports::identity::OperationPermission::Administer),
        }
    }
}

/// Native operation mutability derived from receiver and permission (`QUERY-01`).
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum MethodMutability {
    ReadOnly,
    Mutating,
}

impl MethodMutability {
    pub(crate) fn tokens(self, bombay: &TokenStream2) -> TokenStream2 {
        match self {
            Self::ReadOnly => quote!(#bombay::remote::OperationMutability::ReadOnly),
            Self::Mutating => quote!(#bombay::remote::OperationMutability::Mutating),
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum ParamRole {
    WireArgument,
    RouteKey,
    Context,
}

pub(crate) struct MethodParam<'a> {
    pub(crate) ident: &'a Ident,
    pub(crate) ty: Type,
    pub(crate) role: ParamRole,
    pub(crate) span_attr: Option<Span>,
}

/// One `&self` or `&mut self` method projected into a call.
pub(crate) struct CallMethod<'a> {
    pub(crate) method: &'a ImplItemFn,
    /// The `#[cfg]` attributes that gate the method and everything generated for it.
    pub(crate) conditions: Vec<&'a Attribute>,
    /// Parameters passed on local calls (`WireArgument`, `RouteKey`, and `Context`).
    pub(crate) params: Vec<MethodParam<'a>>,
    /// Whether the authored method takes a trailing `ReplyHandle<Output>` (`B2`).
    pub(crate) deferred_reply: bool,
    /// Caller-visible output type (`T` for both `-> T` and `(..., ReplyHandle<T>)`).
    pub(crate) output: Type,
    pub(crate) permission: MethodPermission,
    pub(crate) mutability: MethodMutability,
}

impl<'a> CallMethod<'a> {
    pub(crate) fn wire_params(&self) -> impl Iterator<Item = &MethodParam<'a>> {
        self.params
            .iter()
            .filter(|param| matches!(param.role, ParamRole::WireArgument | ParamRole::RouteKey))
    }

    pub(crate) fn route_key_param(&self) -> Option<&MethodParam<'a>> {
        self.params
            .iter()
            .find(|param| param.role == ParamRole::RouteKey)
    }

    pub(crate) fn is_unit_output(&self) -> bool {
        matches!(&self.output, Type::Tuple(tuple) if tuple.elems.is_empty())
    }
}

const NOT_OWNED: &str = "actor call arguments and return values must be owned concrete types";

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
pub(crate) fn owned(ty: &Type) -> Result<()> {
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

/// Name the actor wherever `ty` says `Self`.
pub(crate) fn without_self(ty: &Type, actor: &Type) -> Type {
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

pub(crate) fn item_attrs(item: &ImplItem) -> Option<&[Attribute]> {
    match item {
        ImplItem::Const(item) => Some(&item.attrs),
        ImplItem::Fn(item) => Some(&item.attrs),
        ImplItem::Type(item) => Some(&item.attrs),
        ImplItem::Macro(item) => Some(&item.attrs),
        _ => None,
    }
}

pub(crate) fn reject_bombay_attrs(items: &[ImplItem], message: &str) -> Result<()> {
    for item in items {
        if let Some(attrs) = item_attrs(item)
            && let Some(attr) = attrs.iter().find(|attr| attr.path().is_ident("bombay"))
        {
            return Err(Error::new_spanned(attr, message));
        }
        if let ImplItem::Fn(method) = item {
            for input in &method.sig.inputs {
                if let FnArg::Typed(typed) = input
                    && let Some(attr) = typed
                        .attrs
                        .iter()
                        .find(|attr| attr.path().is_ident("bombay"))
                {
                    return Err(Error::new_spanned(attr, message));
                }
            }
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
        let literal: syn::LitStr = value.parse()?;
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

#[derive(Clone, Copy)]
pub(crate) enum ParsedParamAttr {
    Context(Span),
    RouteKey(Span),
}

fn parse_param_bombay_attr(attr: &Attribute) -> Result<ParsedParamAttr> {
    let mut parsed = None;
    attr.parse_nested_meta(|meta| {
        let next = if meta.path.is_ident("context") {
            ParsedParamAttr::Context(syn::spanned::Spanned::span(&meta.path))
        } else if meta.path.is_ident("route_key") {
            ParsedParamAttr::RouteKey(syn::spanned::Spanned::span(&meta.path))
        } else {
            return Err(meta.error(
                "unknown parameter `#[bombay(...)]` attribute; expected `context` or `route_key`",
            ));
        };
        if parsed.is_some() {
            return Err(meta.error("duplicate entry in parameter `#[bombay(...)]`"));
        }
        parsed = Some(next);
        Ok(())
    })?;
    parsed.ok_or_else(|| {
        Error::new_spanned(
            attr,
            "empty parameter `#[bombay(...)]` attribute; expected `context` or `route_key`",
        )
    })
}

pub(crate) fn is_call_method(method: &ImplItemFn) -> bool {
    method
        .sig
        .receiver()
        .is_some_and(|receiver| matches!(receiver.kind, ReceiverKind::Reference(..)))
}

fn is_shared_receiver(method: &ImplItemFn) -> bool {
    method
        .sig
        .receiver()
        .is_some_and(|receiver| matches!(receiver.kind, ReceiverKind::Reference(_, _, None)))
}

pub(crate) struct ExtractedMethodMeta {
    pub(crate) permission: MethodPermission,
    pub(crate) param_attrs: Vec<Option<ParsedParamAttr>>,
}

fn reject_non_call_bombay_attrs(method: &ImplItemFn) -> Result<()> {
    if let Some(attr) = method
        .attrs
        .iter()
        .find(|attr| attr.path().is_ident("bombay"))
    {
        return Err(Error::new_spanned(
            attr,
            "`#[bombay(...)]` applies only to `&self` or `&mut self` methods of a `#[bombay::actor(remote)]` impl",
        ));
    }
    for input in &method.sig.inputs {
        if let FnArg::Typed(typed) = input
            && let Some(attr) = typed
                .attrs
                .iter()
                .find(|attr| attr.path().is_ident("bombay"))
        {
            return Err(Error::new_spanned(
                attr,
                "`#[bombay(...)]` parameter attributes apply only to `&self` or `&mut self` methods",
            ));
        }
    }
    Ok(())
}

fn extract_param_attrs(
    method: &mut ImplItemFn,
    is_remote: bool,
) -> Result<Vec<Option<ParsedParamAttr>>> {
    let mut param_attrs = Vec::new();
    for input in method.sig.inputs.iter_mut().skip(1) {
        let FnArg::Typed(typed) = input else {
            param_attrs.push(None);
            continue;
        };
        let mut found = None;
        for attr in &typed.attrs {
            if !attr.path().is_ident("bombay") {
                continue;
            }
            if !is_remote {
                return Err(Error::new_spanned(
                    attr,
                    "parameter `#[bombay(...)]` attributes require `#[bombay::actor(remote)]`",
                ));
            }
            let parsed = parse_param_bombay_attr(attr)?;
            if found.is_some() {
                return Err(Error::new_spanned(
                    attr,
                    "duplicate `#[bombay(...)]` attribute on this parameter",
                ));
            }
            found = Some(parsed);
        }
        typed.attrs.retain(|attr| !attr.path().is_ident("bombay"));
        param_attrs.push(found);
    }
    Ok(param_attrs)
}

pub(crate) fn extract_method_meta(
    items: &mut [ImplItem],
    is_remote: bool,
) -> Result<Vec<Option<ExtractedMethodMeta>>> {
    let mut metas = Vec::with_capacity(items.len());
    for item in items {
        let ImplItem::Fn(method) = item else {
            if let Some(attrs) = item_attrs(item)
                && let Some(attr) = attrs.iter().find(|attr| attr.path().is_ident("bombay"))
            {
                return Err(Error::new_spanned(
                    attr,
                    "`#[bombay(...)]` applies only to `&self` or `&mut self` methods of a `#[bombay::actor(remote)]` impl",
                ));
            }
            metas.push(None);
            continue;
        };
        if !is_call_method(method) {
            reject_non_call_bombay_attrs(method)?;
            metas.push(None);
            continue;
        }
        if !is_remote
            && let Some(attr) = method
                .attrs
                .iter()
                .find(|attr| attr.path().is_ident("bombay"))
        {
            return Err(Error::new_spanned(
                attr,
                "`#[bombay(permission = ...)]` requires `#[bombay::actor(remote)]`",
            ));
        }
        let mut declared_perm = None;
        for attr in &method.attrs {
            if !attr.path().is_ident("bombay") {
                continue;
            }
            let permission = parse_method_permission_attr(attr)?;
            if declared_perm.is_some() {
                return Err(Error::new_spanned(
                    attr,
                    "duplicate `#[bombay(permission = ...)]` attribute on this method",
                ));
            }
            declared_perm = Some(permission);
        }
        method.attrs.retain(|attr| !attr.path().is_ident("bombay"));
        let param_attrs = extract_param_attrs(method, is_remote)?;
        metas.push(Some(ExtractedMethodMeta {
            permission: declared_perm.unwrap_or(MethodPermission::Send),
            param_attrs,
        }));
    }
    Ok(metas)
}

fn reply_handle_inner(ty: &Type) -> Option<&Type> {
    let Type::Path(path) = ty else {
        return None;
    };
    let segment = path.path.segments.last()?;
    if segment.ident != "ReplyHandle" {
        return None;
    }
    let PathArguments::AngleBracketed(generic) = &segment.arguments else {
        return None;
    };
    if generic.args.len() != 1 {
        return None;
    }
    match generic.args.first()? {
        GenericArgument::Type(inner) => Some(inner),
        _ => None,
    }
}

fn is_call_context_type(ty: &Type) -> bool {
    let Type::Path(path) = ty else {
        return false;
    };
    path.path
        .segments
        .last()
        .is_some_and(|segment| segment.ident == "CallContext" && segment.arguments.is_none())
}

struct ParsedMethodParams<'a> {
    params: Vec<MethodParam<'a>>,
    deferred_reply_output: Option<Type>,
}

fn validate_call_signature(signature: &syn::Signature) -> Result<()> {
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
    Ok(())
}

fn parse_call_params<'a>(
    signature: &'a syn::Signature,
    actor: &Type,
    meta: &ExtractedMethodMeta,
    is_remote: bool,
) -> Result<ParsedMethodParams<'a>> {
    let raw_inputs: Vec<&FnArg> = signature.inputs.iter().skip(1).collect();
    let total_params = raw_inputs.len();
    let mut params = Vec::new();
    let mut deferred_reply_output: Option<Type> = None;
    let mut context_count = 0_usize;
    let mut route_key_count = 0_usize;

    for (index, input) in raw_inputs.into_iter().enumerate() {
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
        let attr_role = meta.param_attrs.get(index).copied().flatten();
        if let Some(inner) = reply_handle_inner(&argument.ty) {
            if index + 1 != total_params {
                return Err(Error::new_spanned(
                    &argument.ty,
                    "`ReplyHandle<T>` must be the trailing parameter of an actor method",
                ));
            }
            if let Some(parsed) = attr_role {
                let span = match parsed {
                    ParsedParamAttr::Context(span) | ParsedParamAttr::RouteKey(span) => span,
                };
                return Err(Error::new(
                    span,
                    "`#[bombay(...)]` parameter attributes cannot be applied to `ReplyHandle<T>`",
                ));
            }
            owned(inner)?;
            deferred_reply_output = Some(without_self(inner, actor));
            continue;
        }

        owned(&argument.ty)?;
        let cleaned_ty = without_self(&argument.ty, actor);
        let (role, span_attr) = match attr_role {
            Some(ParsedParamAttr::Context(span)) => (ParamRole::Context, Some(span)),
            Some(ParsedParamAttr::RouteKey(span)) => {
                if is_call_context_type(&cleaned_ty) {
                    return Err(Error::new(
                        span,
                        "`CallContext` cannot be marked `#[bombay(route_key)]`",
                    ));
                }
                (ParamRole::RouteKey, Some(span))
            }
            None if is_remote && is_call_context_type(&cleaned_ty) => (ParamRole::Context, None),
            None => (ParamRole::WireArgument, None),
        };
        match role {
            ParamRole::Context => {
                context_count += 1;
                if context_count > 1 {
                    return Err(Error::new_spanned(
                        &argument.ty,
                        "at most one `CallContext` parameter may be declared on a remote actor method",
                    ));
                }
            }
            ParamRole::RouteKey => {
                route_key_count += 1;
                if route_key_count > 1 {
                    return Err(Error::new_spanned(
                        &argument.ty,
                        "at most one `#[bombay(route_key)]` parameter may be declared per method",
                    ));
                }
            }
            ParamRole::WireArgument => {}
        }
        params.push(MethodParam {
            ident: &name.ident,
            ty: cleaned_ty,
            role,
            span_attr,
        });
    }
    Ok(ParsedMethodParams {
        params,
        deferred_reply_output,
    })
}

pub(crate) fn call_method<'a>(
    method: &'a ImplItemFn,
    actor: &Type,
    meta: &ExtractedMethodMeta,
    is_remote: bool,
) -> Result<Option<CallMethod<'a>>> {
    if !is_call_method(method) {
        return Ok(None);
    }
    validate_call_signature(&method.sig)?;
    let ParsedMethodParams {
        params,
        deferred_reply_output,
    } = parse_call_params(&method.sig, actor, meta, is_remote)?;

    let authored_output = match &method.sig.output {
        ReturnType::Default => parse_quote!(()),
        ReturnType::Type(_, output) => {
            owned(output)?;
            without_self(output, actor)
        }
    };
    let (deferred_reply, output) = match deferred_reply_output {
        Some(reply_out) => (true, reply_out),
        None => (false, authored_output),
    };
    let mutability =
        if is_shared_receiver(method) && matches!(meta.permission, MethodPermission::Send) {
            MethodMutability::ReadOnly
        } else {
            MethodMutability::Mutating
        };
    Ok(Some(CallMethod {
        method,
        conditions: method
            .attrs
            .iter()
            .filter(|attribute| attribute.path().is_ident("cfg"))
            .collect(),
        params,
        deferred_reply,
        output,
        permission: meta.permission,
        mutability,
    }))
}

pub(crate) fn documentation(attributes: &[Attribute]) -> impl Iterator<Item = &Attribute> {
    attributes
        .iter()
        .filter(|attribute| attribute.path().is_ident("doc"))
}

pub(crate) fn local_positions(call: &CallMethod<'_>) -> Vec<Ident> {
    (0..call.params.len())
        .map(|index| Ident::new(&format!("__bombay_arg_{index}"), Span::mixed_site()))
        .collect()
}

/// The call enum and the `MethodCalls` dispatch that runs each method.
pub(crate) fn call_type(
    calls: &[CallMethod<'_>],
    actor: &Type,
    bombay: &TokenStream2,
    reply: &Ident,
) -> TokenStream2 {
    let variants = calls.iter().map(|call| {
        let name = &call.method.sig.ident;
        let conditions = &call.conditions;
        let argument_types = call.params.iter().map(|param| &param.ty);
        let output = &call.output;
        quote! {
            #(#conditions)*
            #name(#(#argument_types,)* #bombay::CallReply<#output>)
        }
    });
    let answers = calls.iter().map(|call| {
        let name = &call.method.sig.ident;
        let conditions = &call.conditions;
        let positions = local_positions(call);
        if call.deferred_reply {
            quote! {
                #(#conditions)*
                Call::#name(#(#positions,)* #reply) => {
                    #bombay::IntoMethodAnswer::into_method_answer(
                        <#actor>::#name(self #(, #positions)*, #bombay::ReplyHandle::from(#reply))
                    )
                }
            }
        } else {
            quote! {
                #(#conditions)*
                Call::#name(#(#positions,)* #reply) => {
                    #reply.respond(<#actor>::#name(self #(, #positions)*))
                }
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

fn client_method_tokens(
    call: &CallMethod<'_>,
    bombay: &TokenStream2,
    reply: &Ident,
) -> TokenStream2 {
    let name = &call.method.sig.ident;
    let visibility = &call.method.vis;
    let conditions = &call.conditions;
    let docs = documentation(&call.method.attrs);
    let arguments: Vec<&Ident> = call.params.iter().map(|p| p.ident).collect();
    let argument_types: Vec<&Type> = call.params.iter().map(|p| &p.ty).collect();
    let output = &call.output;
    quote! {
        #(#conditions)*
        #(#docs)*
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
}

fn forward_method_tokens(
    call: &CallMethod<'_>,
    bombay: &TokenStream2,
    reply: &Ident,
    forwarded_reply: &Ident,
) -> TokenStream2 {
    let name = &call.method.sig.ident;
    let visibility = &call.method.vis;
    let conditions = &call.conditions;
    let arguments: Vec<&Ident> = call.params.iter().map(|p| p.ident).collect();
    let argument_types: Vec<&Type> = call.params.iter().map(|p| &p.ty).collect();
    let output = &call.output;
    quote! {
        #(#conditions)*
        #[allow(dead_code, reason = "the forward client mirrors every actor method")]
        #visibility fn #name(
            &self
            #(, #arguments: #argument_types)*,
            #forwarded_reply: #bombay::ReplyHandle<#output>,
        ) -> #bombay::Answer {
            self.local
                .deliver_with_reply(#forwarded_reply, move |#reply| {
                    Call::#name(#(#arguments,)* #reply)
                })
        }
    }
}

fn cast_method_tokens(call: &CallMethod<'_>, bombay: &TokenStream2) -> TokenStream2 {
    let name = &call.method.sig.ident;
    let visibility = &call.method.vis;
    let conditions = &call.conditions;
    let arguments: Vec<&Ident> = call.params.iter().map(|p| p.ident).collect();
    let argument_types: Vec<&Type> = call.params.iter().map(|p| &p.ty).collect();
    quote! {
        #(#conditions)*
        #[allow(dead_code, reason = "the cast client mirrors every unit-output actor method")]
        #visibility fn #name(
            &self
            #(, #arguments: #argument_types)*
        ) -> #bombay::Answer {
            self.local
                .deliver(Call::#name(#(#arguments,)* #bombay::CallReply::detached()))
        }
    }
}

fn try_tell_method_tokens(call: &CallMethod<'_>, bombay: &TokenStream2) -> TokenStream2 {
    let name = &call.method.sig.ident;
    let visibility = &call.method.vis;
    let conditions = &call.conditions;
    let docs = documentation(&call.method.attrs);
    let arguments: Vec<&Ident> = call.params.iter().map(|p| p.ident).collect();
    let argument_types: Vec<&Type> = call.params.iter().map(|p| &p.ty).collect();
    quote! {
        #(#conditions)*
        #(#docs)*
        ///
        /// Attempts the mailbox at once, without waiting for capacity. For
        /// external boundaries only, never inside a pure actor transition.
        ///
        /// # Errors
        /// Returns the `LocalTrySendError` when the call was not delivered.
        #[allow(dead_code, reason = "the try-tell client mirrors every unit-returning actor method")]
        #visibility fn #name(
            &self
            #(, #arguments: #argument_types)*
        ) -> ::core::result::Result<(), #bombay::LocalTrySendError<()>> {
            self.local
                .try_send(Call::#name(#(#arguments,)* #bombay::CallReply::detached()))
                .map_err(|refused| refused.map_message(|_| ()))
        }
    }
}

/// The local async client (`Client`), non-blocking reply-delegation client (`ForwardClient`),
/// fire-and-forget unit-method client (`CastClient`), and synchronous unit-method attempt
/// client (`TryTellClient`).
pub(crate) fn client(
    calls: &[CallMethod<'_>],
    actor: &Type,
    bombay: &TokenStream2,
    reply: &Ident,
) -> TokenStream2 {
    let forwarded_reply = Ident::new("__bombay_forwarded_reply", Span::mixed_site());
    let methods = calls
        .iter()
        .map(|call| client_method_tokens(call, bombay, reply));
    let forward_methods = calls
        .iter()
        .map(|call| forward_method_tokens(call, bombay, reply, &forwarded_reply));
    let cast_methods = calls
        .iter()
        .filter(|call| call.is_unit_output())
        .map(|call| cast_method_tokens(call, bombay));
    let try_tell_methods = calls
        .iter()
        .filter(|call| call.is_unit_output() && !call.deferred_reply)
        .map(|call| try_tell_method_tokens(call, bombay));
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

        #[doc(hidden)]
        #[allow(missing_docs, reason = "generated forward client reached through `ActorRef::forward`")]
        pub struct ForwardClient {
            local: #bombay::LocalClient<#actor>,
        }

        impl ::core::convert::From<#bombay::LocalClient<#actor>> for ForwardClient {
            fn from(local: #bombay::LocalClient<#actor>) -> Self {
                Self { local }
            }
        }

        impl ForwardClient {
            #(#forward_methods)*
        }

        impl #bombay::ForwardCalls for #actor {
            type ForwardClient = ForwardClient;
        }

        #[doc(hidden)]
        #[allow(missing_docs, reason = "generated cast client reached through `ActorRef::cast`")]
        pub struct CastClient {
            #[allow(
                dead_code,
                reason = "value-returning actors project a zero-method cast client"
            )]
            local: #bombay::LocalClient<#actor>,
        }

        impl ::core::convert::From<#bombay::LocalClient<#actor>> for CastClient {
            fn from(local: #bombay::LocalClient<#actor>) -> Self {
                Self { local }
            }
        }

        impl CastClient {
            #(#cast_methods)*
        }

        impl #bombay::CastCalls for #actor {
            type CastClient = CastClient;
        }

        #[doc(hidden)]
        #[allow(missing_docs, reason = "generated try-tell client reached through `ActorRef::try_tell`")]
        pub struct TryTellClient {
            #[allow(
                dead_code,
                reason = "value-returning actors project a zero-method try-tell client"
            )]
            local: #bombay::LocalClient<#actor>,
        }

        impl ::core::convert::From<#bombay::LocalClient<#actor>> for TryTellClient {
            fn from(local: #bombay::LocalClient<#actor>) -> Self {
                Self { local }
            }
        }

        impl TryTellClient {
            #(#try_tell_methods)*
        }

        impl #bombay::TryTellCalls for #actor {
            type TryTellClient = TryTellClient;
        }
    }
}
