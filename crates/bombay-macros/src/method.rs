//! Method-actor call extraction, method and parameter attribute validation, and the call enum (`B2`, `B3`, `B4`).

use proc_macro2::{Span, TokenStream as TokenStream2, TokenTree};
use quote::{ToTokens, quote};
use syn::{
    Attribute, Error, FnArg, GenericArgument, Ident, ImplItem, ImplItemFn, Pat, PathArguments,
    ReceiverKind, Result, ReturnType, Safety, Type, parse_quote,
};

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
    /// How the authored method answers its caller.
    pub(crate) shape: AnswerShape,
    /// Caller-visible output type (`T` for both `-> T` and `(..., ReplyHandle<T>)`).
    pub(crate) output: Type,
    pub(crate) permission: MethodPermission,
    pub(crate) mutability: MethodMutability,
}

/// How one actor method answers its caller.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum AnswerShape {
    /// `fn(...) -> T`: the turn stages `T` itself.
    Immediate,
    /// `fn(..., reply: ReplyHandle<T>)`: the method decides when to answer (`B2`).
    Deferred,
    /// `fn(...) -> ActorAnswer<Self>`: the call answers `()` once the staged
    /// answer, its continuations included, ran to its end.
    Staged,
    /// `async fn(&self, ...) -> T`: an effect computes `T` after the turn.
    Effect,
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

const METHOD_ATTR_EXPECTED: &str =
    "expected `permission = \"send\" | \"stop\" | \"administer\"`, `read_only`, or `mutating`";

/// The method-level `#[bombay(...)]` entries of one remote actor method.
#[derive(Default)]
pub(crate) struct MethodAttrs {
    permission: Option<MethodPermission>,
    mutability: Option<DeclaredMutability>,
}

/// A `read_only` or `mutating` entry and where it was written.
#[derive(Clone, Copy)]
pub(crate) struct DeclaredMutability {
    mutability: MethodMutability,
    span: Span,
}

fn parse_method_attr(attr: &Attribute, parsed: &mut MethodAttrs) -> Result<()> {
    let mut entries = 0_usize;
    attr.parse_nested_meta(|meta| {
        entries += 1;
        let span = syn::spanned::Spanned::span(&meta.path);
        let declared = if meta.path.is_ident("read_only") {
            MethodMutability::ReadOnly
        } else if meta.path.is_ident("mutating") {
            MethodMutability::Mutating
        } else if meta.path.is_ident("permission") {
            if parsed.permission.is_some() {
                return Err(Error::new_spanned(
                    attr,
                    "duplicate `#[bombay(permission = ...)]` attribute on this method",
                ));
            }
            let literal: syn::LitStr = meta.value()?.parse()?;
            parsed.permission = Some(match literal.value().as_str() {
                "send" => MethodPermission::Send,
                "stop" => MethodPermission::Stop,
                "administer" => MethodPermission::Administer,
                _ => {
                    return Err(Error::new_spanned(
                        literal,
                        "unknown operation permission; expected `\"send\"`, `\"stop\"`, or `\"administer\"`",
                    ));
                }
            });
            return Ok(());
        } else {
            return Err(meta.error(format!(
                "unknown `#[bombay(...)]` attribute; {METHOD_ATTR_EXPECTED}"
            )));
        };
        match parsed.mutability {
            Some(existing) if existing.mutability == declared => Err(meta.error(
                "duplicate `read_only` or `mutating` entry in `#[bombay(...)]`",
            )),
            Some(_) => Err(meta.error(
                "a remote actor method is either `read_only` or `mutating`, not both",
            )),
            None => {
                parsed.mutability = Some(DeclaredMutability {
                    mutability: declared,
                    span,
                });
                Ok(())
            }
        }
    })?;
    if entries == 0 {
        return Err(Error::new_spanned(
            attr,
            format!("empty `#[bombay(...)]` attribute; {METHOD_ATTR_EXPECTED}"),
        ));
    }
    Ok(())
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
    pub(crate) attrs: MethodAttrs,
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
        let mut attrs = MethodAttrs::default();
        for attr in method
            .attrs
            .iter()
            .filter(|attr| attr.path().is_ident("bombay"))
        {
            parse_method_attr(attr, &mut attrs)?;
        }
        method.attrs.retain(|attr| !attr.path().is_ident("bombay"));
        let param_attrs = extract_param_attrs(method, is_remote)?;
        metas.push(Some(ExtractedMethodMeta { attrs, param_attrs }));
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

struct ParsedMethodParams<'a> {
    params: Vec<MethodParam<'a>>,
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
            return Err(Error::new_spanned(
                asyncness,
                "async actor methods require &self (with Self: Clone + Sync) so the synchronous actor fold never borrows &mut self across .await; take a trailing ReplyHandle<T> and return reply.respond_async(...) to mutate &mut self first",
            ));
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
        conditions: method
            .attrs
            .iter()
            .filter(|attribute| attribute.path().is_ident("cfg"))
            .collect(),
        params,
        shape,
        output,
        permission,
        mutability,
    }))
}

/// `&mut self` and lifecycle permissions mutate; a synchronous `&self` send
/// reads unless declared `mutating`; an `async fn(&self, ...)` send mutates
/// (fail-closed) unless declared `read_only`; a method whose return type
/// names `ActorAnswer` at any depth always mutates.
fn method_mutability(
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

/// The answer `staged`, the call of a method that takes a `ReplyHandle`,
/// converts into.
fn deferred_answer(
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

/// The call enum and the `MethodCalls` dispatch that runs each method.
pub(crate) fn call_type(
    calls: &[CallMethod<'_>],
    actor: &Type,
    bombay: &TokenStream2,
    reply: &Ident,
    generics: &ActorGenerics,
) -> TokenStream2 {
    let (impl_generics, ty_generics, where_clause) = generics.generics.split_for_impl();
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
    let answers = calls
        .iter()
        .map(|call| answer_arm(call, actor, bombay, reply));
    let unread = calls.iter().map(|call| {
        let name = &call.method.sig.ident;
        let conditions = &call.conditions;
        quote! {
            #(#conditions)*
            __BombayCall::#name(.., #reply) => #reply.settle_unread(),
        }
    });
    let phantom = generics.phantom_variant();
    let never = never_binding();
    let (phantom_answer, phantom_unread) = phantom
        .as_ref()
        .map(|_| {
            (
                quote!(__BombayCall::__BombayPhantom(#never, _) => match #never {}),
                quote!(__BombayCall::__BombayPhantom(#never, _) => match *#never {}),
            )
        })
        .unzip();
    quote! {
        #[doc(hidden)]
        #[allow(
            missing_docs,
            non_camel_case_types,
            reason = "one generated call per actor method, named after it"
        )]
        pub enum __BombayCall #impl_generics #where_clause {
            #(#variants,)*
            #phantom
        }

        impl #impl_generics #bombay::MethodCalls for #actor #where_clause {
            type Call = __BombayCall #ty_generics;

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
                    #phantom_unread
                }
            }
        }
    }
}
