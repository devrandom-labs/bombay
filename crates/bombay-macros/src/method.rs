//! Method-actor call extraction and the call enum (`B2`, `B3`, `B4`).

use proc_macro2::{Span, TokenStream as TokenStream2, TokenTree};
use quote::{ToTokens, quote};
use syn::{
    Attribute, Error, FnArg, GenericArgument, Ident, ImplItemFn, Pat, PathArguments, ReceiverKind,
    Result, ReturnType, Safety, Type, TypeGenerics, parse_quote,
};

use crate::attributes::{
    CallPriority, DeclaredMutability, ExtractedMethodMeta, FlowKeyAttr, ParsedParamAttr, StashRole,
};
use crate::batch::{BatchCall, batch_arms, batch_items, batch_method};
use crate::generics::{ActorGenerics, never_binding};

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

pub(crate) struct MethodParam {
    pub(crate) ident: Ident,
    pub(crate) ty: Type,
    pub(crate) role: ParamRole,
    pub(crate) span_attr: Option<Span>,
    /// Where `#[bombay(flow_key)]` marks this argument as the call's flow.
    pub(crate) flow_key: Option<Span>,
}

/// One `&self` or `&mut self` method projected into a call.
pub(crate) struct CallMethod<'a> {
    pub(crate) method: &'a ImplItemFn,
    /// The `#[cfg]` attributes that gate the method and everything generated for it.
    pub(crate) conditions: Vec<&'a Attribute>,
    /// Parameters passed on local calls (`WireArgument`, `RouteKey`, and `Context`).
    pub(crate) params: Vec<MethodParam>,
    /// How the authored method answers its caller.
    pub(crate) shape: AnswerShape,
    /// Caller-visible output type (`T` for both `-> T` and `(..., ReplyHandle<T>)`).
    pub(crate) output: Type,
    pub(crate) permission: MethodPermission,
    pub(crate) mutability: MethodMutability,
    pub(crate) priority: CallPriority,
    pub(crate) stash: StashRole,
    /// The method-level `flow_key = path`.
    pub(crate) flow_key: Option<FlowKeyAttr>,
    /// The batch types of the actor's one `#[bombay(batch)]` method.
    pub(crate) batch: Option<BatchCall>,
}

/// How one actor method answers its caller.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum AnswerShape {
    /// `fn(...) -> T`: the turn stages `T` itself.
    Immediate,
    /// `fn(..., reply: ReplyHandle<T>)`: the method decides when to answer
    /// (`B2`). A `#[bombay(batch)]` method answers through each `BatchedCall`.
    Deferred,
    /// `fn(...) -> ActorAnswer<Self>`: the call answers `()` once the staged
    /// answer, its continuations included, ran to its end.
    Staged,
    /// `async fn(&self, ...) -> T`: an effect computes `T` after the turn, on
    /// a clone of the actor.
    Effect,
}

impl CallMethod<'_> {
    pub(crate) fn wire_params(&self) -> impl Iterator<Item = &MethodParam> {
        self.params
            .iter()
            .filter(|param| matches!(param.role, ParamRole::WireArgument | ParamRole::RouteKey))
    }

    pub(crate) fn route_key_param(&self) -> Option<&MethodParam> {
        self.params
            .iter()
            .find(|param| param.role == ParamRole::RouteKey)
    }

    pub(crate) fn is_unit_output(&self) -> bool {
        is_unit(&self.output)
    }

    /// The value of the call enum that carries `arguments` and `reply`.
    pub(crate) fn call_value(
        &self,
        arguments: &[&Ident],
        reply: &TokenStream2,
        bombay: &TokenStream2,
    ) -> TokenStream2 {
        let name = &self.method.sig.ident;
        self.batch.as_ref().map_or_else(
            || quote!(__BombayCall::#name(#(#arguments,)* #reply)),
            |BatchCall { item, .. }| {
                quote! {
                    __BombayCall::#name(
                        <#item>::new(#(#arguments,)* #bombay::ReplyHandle::from(#reply))
                    )
                }
            },
        )
    }

    /// One `match` arm over the call enum that maps this method's calls to
    /// `value`, whatever they carry.
    pub(crate) fn arm(&self, value: &TokenStream2) -> TokenStream2 {
        let name = &self.method.sig.ident;
        let conditions = &self.conditions;
        let batch = self.batch.as_ref().map(|_| {
            quote! {
                #(#conditions)*
                __BombayCall::__BombayBatch(..) => #value,
            }
        });
        quote! {
            #(#conditions)*
            __BombayCall::#name(..) => #value,
            #batch
        }
    }
}

pub(crate) fn is_unit(ty: &Type) -> bool {
    matches!(ty, Type::Tuple(tuple) if tuple.elems.is_empty())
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
        Type::Reference(reference) => {
            let mut reference = reference.clone();
            *reference.elem = without_self(&reference.elem, actor);
            Type::Reference(reference)
        }
        Type::Slice(slice) => {
            let mut slice = slice.clone();
            *slice.elem = without_self(&slice.elem, actor);
            Type::Slice(slice)
        }
        Type::Ptr(pointer) => {
            let mut pointer = pointer.clone();
            *pointer.elem = without_self(&pointer.elem, actor);
            Type::Ptr(pointer)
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

pub(crate) fn is_call_method(method: &ImplItemFn) -> bool {
    method
        .sig
        .receiver()
        .is_some_and(|receiver| matches!(receiver.kind, ReceiverKind::Reference(..)))
}

pub(crate) fn is_shared_receiver(method: &ImplItemFn) -> bool {
    method
        .sig
        .receiver()
        .is_some_and(|receiver| matches!(receiver.kind, ReceiverKind::Reference(_, _, None)))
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

fn is_actor_answer(ty: &Type) -> bool {
    let Type::Path(path) = ty else {
        return false;
    };
    path.path
        .segments
        .last()
        .is_some_and(|segment| segment.ident == "ActorAnswer")
}

fn returns_actor_answer(method: &ImplItemFn) -> bool {
    matches!(&method.sig.output, ReturnType::Type(_, output) if is_actor_answer(output))
}

/// Whether `tokens` name `ActorAnswer` anywhere: the type itself, a generic
/// argument such as `Option<ActorAnswer<Self>>`, or a tuple or array member.
fn names_actor_answer(tokens: TokenStream2) -> bool {
    tokens.into_iter().any(|token| match token {
        TokenTree::Ident(ident) => ident == "ActorAnswer",
        TokenTree::Group(group) => names_actor_answer(group.stream()),
        TokenTree::Punct(_) | TokenTree::Literal(_) => false,
    })
}

/// Whether the method's return type names `ActorAnswer` at any depth. An
/// alias hides the name from the macro; the generated dispatch of a
/// read-only method refuses that one by type.
fn mentions_actor_answer(method: &ImplItemFn) -> bool {
    matches!(
        &method.sig.output,
        ReturnType::Type(_, output) if names_actor_answer(output.to_token_stream())
    )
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

struct ParsedMethodParams {
    params: Vec<MethodParam>,
    deferred_reply_output: Option<Type>,
}

fn validate_call_signature(signature: &syn::Signature) -> Result<()> {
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

fn parse_call_params(
    signature: &syn::Signature,
    actor: &Type,
    meta: &ExtractedMethodMeta,
    is_remote: bool,
) -> Result<ParsedMethodParams> {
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
        let attrs = meta.param_attrs.get(index).copied().unwrap_or_default();
        if let Some(inner) = reply_handle_inner(&argument.ty) {
            if index + 1 != total_params {
                return Err(Error::new_spanned(
                    &argument.ty,
                    "`ReplyHandle<T>` must be the trailing parameter of an actor method",
                ));
            }
            if let Some(span) = attrs.span() {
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
        let (role, span_attr) = match attrs.role {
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
        if let (ParamRole::Context, Some(span)) = (role, attrs.flow_key) {
            return Err(Error::new(
                span,
                "a `CallContext` is no flow key; a remote actor keys its calls by their verified caller unless you mark another argument",
            ));
        }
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
            ident: name.ident.clone(),
            ty: cleaned_ty,
            role,
            span_attr,
            flow_key: attrs.flow_key,
        });
    }
    Ok(ParsedMethodParams {
        params,
        deferred_reply_output,
    })
}

/// Why an `async fn(&mut self, ...)` is no actor method.
pub(crate) const ASYNC_RECEIVER: &str = "async actor methods require &self (with Self: Clone + Sync) so the synchronous actor fold never borrows &mut self across .await; take a trailing ReplyHandle<T> and return reply.respond_async(...) to mutate &mut self first";

pub(crate) fn conditions(method: &ImplItemFn) -> Vec<&Attribute> {
    method
        .attrs
        .iter()
        .filter(|attribute| attribute.path().is_ident("cfg"))
        .collect()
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
    if let Some(batch) = &meta.attrs.batch {
        return batch_method(method, actor, meta, batch).map(Some);
    }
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
    let staged = returns_actor_answer(method);
    let (deferred_reply, output) = match deferred_reply_output {
        Some(reply_out) => (true, reply_out),
        None if staged => (false, parse_quote!(())),
        None => (false, authored_output),
    };
    let shape = match (&method.sig.asyncness, deferred_reply) {
        (Some(_), _) => AnswerShape::Effect,
        (None, true) => AnswerShape::Deferred,
        (None, false) if staged => AnswerShape::Staged,
        (None, false) => AnswerShape::Immediate,
    };
    if let Some(asyncness) = &method.sig.asyncness {
        if staged {
            return Err(Error::new_spanned(
                asyncness,
                "an async actor method cannot return `ActorAnswer`; remove async and stage the awaited work with `Answer::then`",
            ));
        }
        if !is_shared_receiver(method) {
            return Err(Error::new_spanned(asyncness, ASYNC_RECEIVER));
        }
        if deferred_reply {
            return Err(Error::new_spanned(
                asyncness,
                "async actor methods return their output directly; remove ReplyHandle<T> or remove async",
            ));
        }
    }
    let permission = meta.attrs.permission.unwrap_or(MethodPermission::Send);
    let mutability = method_mutability(method, permission, meta.attrs.mutability)?;
    Ok(Some(CallMethod {
        method,
        conditions: conditions(method),
        params,
        shape,
        output,
        permission,
        mutability,
        priority: meta.attrs.priority.unwrap_or_default(),
        stash: meta.attrs.stash,
        flow_key: meta.attrs.flow_key.clone(),
        batch: None,
    }))
}

/// `&mut self` and lifecycle permissions mutate; a synchronous `&self` send
/// reads unless declared `mutating`; an `async fn(&self, ...)` send mutates
/// (fail-closed) unless declared `read_only`; a method whose return type
/// names `ActorAnswer` at any depth always mutates.
pub(crate) fn method_mutability(
    method: &ImplItemFn,
    permission: MethodPermission,
    declared: Option<DeclaredMutability>,
) -> Result<MethodMutability> {
    let shared_send = is_shared_receiver(method) && matches!(permission, MethodPermission::Send);
    let staged = mentions_actor_answer(method);
    match declared {
        Some(DeclaredMutability {
            mutability: MethodMutability::ReadOnly,
            span,
        }) if staged => Err(Error::new(
            span,
            "an actor method returning `ActorAnswer` folds continuations into `&mut self` and cannot be `read_only`",
        )),
        Some(DeclaredMutability {
            mutability: MethodMutability::ReadOnly,
            span,
        }) if !is_shared_receiver(method) => Err(Error::new(
            span,
            "a `&mut self` actor method cannot be `read_only`",
        )),
        Some(DeclaredMutability {
            mutability: MethodMutability::ReadOnly,
            span,
        }) if !shared_send => Err(Error::new(
            span,
            "a `stop` or `administer` actor method mutates and cannot be `read_only`",
        )),
        Some(declared) => Ok(declared.mutability),
        None if shared_send && method.sig.asyncness.is_none() && !staged => {
            Ok(MethodMutability::ReadOnly)
        }
        None => Ok(MethodMutability::Mutating),
    }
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

/// The answer that `staged` converts into: the call of a method that answers
/// through a `ReplyHandle` or through each `BatchedCall`.
pub(crate) fn deferred_answer(
    staged: &TokenStream2,
    mutability: MethodMutability,
    bombay: &TokenStream2,
) -> TokenStream2 {
    match mutability {
        // A read-only method stages an answer of no actor (`QUERY-01`): one
        // that folds into `Self` does not convert.
        MethodMutability::ReadOnly => quote! {
            #bombay::ActorAnswer::into_actor(
                <_ as #bombay::IntoMethodAnswer<()>>::into_method_answer(#staged)
            )
        },
        MethodMutability::Mutating => quote! {
            #bombay::IntoMethodAnswer::into_method_answer(#staged)
        },
    }
}

/// The `MethodCalls::answer` arm that runs `call` and stages its answer.
fn answer_arm(
    call: &CallMethod<'_>,
    actor: &Type,
    bombay: &TokenStream2,
    reply: &Ident,
) -> TokenStream2 {
    if call.batch.is_some() {
        return batch_arms(call, actor, bombay);
    }
    let name = &call.method.sig.ident;
    let conditions = &call.conditions;
    let positions = local_positions(call);
    let this = Ident::new("__bombay_this", Span::mixed_site());
    let body = match call.shape {
        AnswerShape::Deferred => {
            let staged = quote! {
                <#actor>::#name(self #(, #positions)*, #bombay::ReplyHandle::from(#reply))
            };
            deferred_answer(&staged, call.mutability, bombay)
        }
        AnswerShape::Staged => quote! {
            #bombay::ActorAnswer::finish_unit(
                <#actor>::#name(self #(, #positions)*),
                #reply,
            )
        },
        AnswerShape::Effect => quote! {
            let #this = <#actor as ::core::clone::Clone>::clone(self);
            #bombay::ActorAnswer::from(
                #bombay::ReplyHandle::from(#reply).respond_async(async move {
                    <#actor>::#name(&#this #(, #positions)*).await
                })
            )
        },
        AnswerShape::Immediate => quote! {
            #bombay::ActorAnswer::from(
                #reply.respond(<#actor>::#name(self #(, #positions)*))
            )
        },
    };
    quote! {
        #(#conditions)*
        __BombayCall::#name(#(#positions,)* #reply) => { #body }
    }
}

/// The call enum variants of one method.
fn call_variants(call: &CallMethod<'_>, bombay: &TokenStream2) -> TokenStream2 {
    let name = &call.method.sig.ident;
    let conditions = &call.conditions;
    if let Some(BatchCall { batch, item, .. }) = &call.batch {
        return quote! {
            #(#conditions)*
            #name(#item),
            #(#conditions)*
            __BombayBatch(#batch),
        };
    }
    let argument_types = call.params.iter().map(|param| &param.ty);
    let output = &call.output;
    quote! {
        #(#conditions)*
        #name(#(#argument_types,)* #bombay::CallReply<#output>),
    }
}

/// The arms of one method that answer its unserved call by calling `settle` on
/// the reply.
fn settlement_arms(call: &CallMethod<'_>, reply: &Ident, settle: &Ident) -> TokenStream2 {
    let name = &call.method.sig.ident;
    let conditions = &call.conditions;
    let batch = call.batch.as_ref().map(|_| {
        quote! {
            #(#conditions)*
            __BombayCall::__BombayBatch(batch) => {
                for #reply in &mut batch.items {
                    #reply.#settle();
                }
            }
        }
    });
    quote! {
        #(#conditions)*
        __BombayCall::#name(.., #reply) => #reply.#settle(),
        #batch
    }
}

/// The `MethodCalls` lane items of an actor with a high-priority method.
///
/// Every other actor keeps the trait's single lane.
fn lane_items(
    calls: &[CallMethod<'_>],
    bombay: &TokenStream2,
    phantom: Option<&TokenStream2>,
    ty_generics: &TypeGenerics<'_>,
) -> Option<TokenStream2> {
    if calls
        .iter()
        .all(|call| call.priority == CallPriority::Normal)
    {
        return None;
    }
    let lanes = calls.iter().map(|call| {
        call.arm(&match call.priority {
            CallPriority::High => quote!(#bombay::UserPriority::High),
            CallPriority::Normal => quote!(#bombay::UserPriority::Normal),
        })
    });
    Some(quote! {
        const LANES: #bombay::CallLanes = #bombay::CallLanes::Prioritized;

        #[allow(
            clippy::match_same_arms,
            reason = "one generated arm per actor method names its lane"
        )]
        fn priority(call: &__BombayCall #ty_generics) -> #bombay::UserPriority {
            match call {
                #(#lanes)*
                #phantom
            }
        }
    })
}

/// The arm of the hidden generic variant in a `match` on a borrowed call.
pub(crate) fn borrowed_phantom_arm(generics: &ActorGenerics) -> Option<TokenStream2> {
    let never = never_binding();
    generics
        .phantom_variant()
        .map(|_| quote!(__BombayCall::__BombayPhantom(#never, _) => match *#never {},))
}

/// The call enum and the `MethodCalls` dispatch that runs each method.
pub(crate) fn call_type(
    calls: &[CallMethod<'_>],
    actor: &Type,
    bombay: &TokenStream2,
    reply: &Ident,
    generics: &ActorGenerics,
) -> TokenStream2 {
    let (impl_generics, ty_generics, where_clause) = generics.generics.split_for_impl();
    let variants = calls.iter().map(|call| call_variants(call, bombay));
    let answers = calls
        .iter()
        .map(|call| answer_arm(call, actor, bombay, reply));
    let settle_unread = Ident::new("settle_unread", Span::call_site());
    let unread = calls
        .iter()
        .map(|call| settlement_arms(call, reply, &settle_unread));
    let phantom = generics.phantom_variant();
    let never = never_binding();
    let phantom_answer = phantom
        .as_ref()
        .map(|_| quote!(__BombayCall::__BombayPhantom(#never, _) => match #never {}));
    let phantom_borrowed = borrowed_phantom_arm(generics);
    let lanes = lane_items(calls, bombay, phantom_borrowed.as_ref(), &ty_generics);
    // Only a stashing actor holds calls, or refuses one for a full stash.
    let is_stashing = calls.iter().any(|call| call.stash == StashRole::Release);
    let stash_items = is_stashing.then(|| {
        let settle = Ident::new("settle_stash_full", Span::call_site());
        let arms = calls
            .iter()
            .map(|call| settlement_arms(call, reply, &settle));
        quote! {
            fn behind_stash(self) -> #bombay::StashingActor<Self> {
                #bombay::prelude::StopOnShutdown::into_inner(
                    <Self as #bombay::RegisteredActor>::into_behavior(self),
                )
            }

            fn #settle(call: &mut __BombayCall #ty_generics) {
                match call {
                    #(#arms)*
                    #phantom_borrowed
                }
            }
        }
    });
    let unstashed_impl = (!is_stashing).then(|| {
        quote! {
            impl #impl_generics #bombay::UnstashedCalls for #actor #where_clause {}
        }
    });
    let batches = calls
        .iter()
        .filter_map(|call| batch_items(call, actor, bombay, generics));
    quote! {
        #[doc(hidden)]
        #[allow(
            missing_docs,
            non_camel_case_types,
            reason = "one generated call per actor method, named after it"
        )]
        pub enum __BombayCall #impl_generics #where_clause {
            #(#variants)*
            #phantom
        }

        impl #impl_generics #bombay::MethodCalls for #actor #where_clause {
            type Call = __BombayCall #ty_generics;

            #lanes

            fn answer(
                &mut self,
                call: __BombayCall #ty_generics,
            ) -> #bombay::ActorAnswer<Self> {
                match call {
                    #(#answers)*
                    #phantom_answer
                }
            }

            fn settle_unread(call: &mut __BombayCall #ty_generics) {
                match call {
                    #(#unread)*
                    #phantom_borrowed
                }
            }

            #stash_items
        }

        #unstashed_impl

        #(#batches)*
    }
}
