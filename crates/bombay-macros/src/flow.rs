//! `#[bombay(flow_key)]`: which flow each call of an actor belongs to.

use proc_macro2::{Ident, Span, TokenStream as TokenStream2};
use quote::{ToTokens, quote};
use syn::{Error, ExprPath, ImplItem, Result, ReturnType, Type, parse_quote};

use crate::attributes::FlowKeyAttr;
use crate::generics::ActorGenerics;
use crate::method::{CallMethod, ParamRole, borrowed_phantom_arm, owned, without_self};

const KEY_ARGUMENTS: &str = "`flow_key = path` reads the one argument of a call; mark one parameter of this method with `#[bombay(flow_key)]` instead";

const KEY_FUNCTION: &str = "`flow_key = path` names a function of this `#[bombay::actor]` impl that returns the key: `flow_key = Self::tenant` with `fn tenant(request: &Request) -> Tenant`";

/// How a call yields its flow key.
enum KeySource<'a> {
    /// A clone of the parameter at this position.
    Parameter(usize),
    /// The authored function, applied to the argument at this position, if any.
    Function {
        path: &'a ExprPath,
        argument: Option<usize>,
    },
    /// The authored function, applied to a batch method's request.
    Request { path: &'a ExprPath },
    /// The verified caller of the `CallContext` at this position.
    Caller(usize),
}

struct FlowKey<'a> {
    ty: Type,
    /// Where an error about this key points.
    span: Span,
    source: KeySource<'a>,
}

/// Whether a flow names the key itself, or no key at all for some calls.
#[derive(Clone, Copy, Eq, PartialEq)]
enum FlowCoverage {
    Every,
    Some,
}

impl FlowCoverage {
    fn flow_type(self, key: &Type) -> TokenStream2 {
        match self {
            Self::Every => key.to_token_stream(),
            Self::Some => quote!(::core::option::Option<#key>),
        }
    }

    fn keyed(self, value: &TokenStream2) -> TokenStream2 {
        match self {
            Self::Every => value.clone(),
            Self::Some => quote!(::core::option::Option::Some(#value)),
        }
    }
}

/// The key that `path`, a function of the actor's own impl, returns.
fn returned_key(path: &ExprPath, items: &[ImplItem], actor: &Type) -> Result<Type> {
    let refused = || Error::new_spanned(path, KEY_FUNCTION);
    let name = &path.path.segments.last().ok_or_else(refused)?.ident;
    let function = items
        .iter()
        .find_map(|item| match item {
            ImplItem::Fn(function)
                if &function.sig.ident == name && function.sig.receiver().is_none() =>
            {
                Some(function)
            }
            _ => None,
        })
        .ok_or_else(refused)?;
    match &function.sig.output {
        ReturnType::Default => Err(refused()),
        ReturnType::Type(_, output) => {
            owned(output)?;
            Ok(without_self(output, actor))
        }
    }
}

/// Whether `flow_key` and `batch` name the same function.
fn same_function(key: &ExprPath, select: Option<&ExprPath>) -> bool {
    select.is_some_and(|select| {
        key.to_token_stream().to_string() == select.to_token_stream().to_string()
    })
}

fn extracted_key<'a>(
    call: &'a CallMethod<'_>,
    attr: &'a FlowKeyAttr,
    items: &[ImplItem],
    actor: &Type,
) -> Result<FlowKey<'a>> {
    let path = &attr.extract;
    if let Some(batch) = &call.batch {
        let ty = if same_function(path, batch.select.as_ref()) {
            batch.partition.clone()
        } else {
            returned_key(path, items, actor)?
        };
        return Ok(FlowKey {
            ty,
            span: attr.span,
            source: KeySource::Request { path },
        });
    }
    let mut arguments = call
        .params
        .iter()
        .enumerate()
        .filter(|(_, param)| param.role != ParamRole::Context)
        .map(|(position, _)| position);
    let argument = arguments.next();
    if arguments.next().is_some() {
        return Err(Error::new(attr.span, KEY_ARGUMENTS));
    }
    Ok(FlowKey {
        ty: returned_key(path, items, actor)?,
        span: attr.span,
        source: KeySource::Function { path, argument },
    })
}

/// The key `call` declares on a parameter or on the method.
fn declared_key<'a>(
    call: &'a CallMethod<'_>,
    items: &[ImplItem],
    actor: &Type,
) -> Result<Option<FlowKey<'a>>> {
    let mut marked = call
        .params
        .iter()
        .enumerate()
        .filter_map(|(position, param)| param.flow_key.map(|span| (position, &param.ty, span)));
    let parameter = marked.next();
    if let Some((_, _, second)) = marked.next() {
        return Err(Error::new(
            second,
            "at most one `#[bombay(flow_key)]` parameter may be declared per method",
        ));
    }
    match (parameter, &call.flow_key) {
        (Some((_, _, span)), Some(_)) => Err(Error::new(
            span,
            "a method names its flow key once: on one parameter or with `flow_key = path`, not both",
        )),
        (Some((position, ty, span)), None) => Ok(Some(FlowKey {
            ty: ty.clone(),
            span,
            source: KeySource::Parameter(position),
        })),
        (None, Some(attr)) => extracted_key(call, attr, items, actor).map(Some),
        (None, None) => Ok(None),
    }
}

/// The one key type of the declared keys.
fn shared_key_type(keys: &[Option<FlowKey<'_>>]) -> Result<Option<Type>> {
    let mut declared = keys.iter().flatten();
    let Some(first) = declared.next() else {
        return Ok(None);
    };
    let expected = first.ty.to_token_stream().to_string();
    declared
        .find(|key| key.ty.to_token_stream().to_string() != expected)
        .map_or_else(
            || Ok(Some(first.ty.clone())),
            |other| {
                Err(Error::new(
                    other.span,
                    format!(
                        "every flow key of one actor has the same type; this one is `{}` and an earlier one is `{expected}`",
                        other.ty.to_token_stream()
                    ),
                ))
            },
        )
}

/// Whether `ty` is the identity a `CallContext` verifies.
fn is_principal(ty: &Type) -> bool {
    matches!(ty, Type::Path(path) if path
        .path
        .segments
        .last()
        .is_some_and(|segment| segment.ident == "PrincipalAid"))
}

/// Key every other call that carries a `CallContext` by its verified caller,
/// unless the actor keys its calls by something else.
fn key_by_caller(
    calls: &[CallMethod<'_>],
    keys: &mut [Option<FlowKey<'_>>],
    declared: Option<Type>,
    bombay: &TokenStream2,
) -> Option<Type> {
    if declared.as_ref().is_some_and(|key| !is_principal(key)) {
        return declared;
    }
    let principal =
        declared.unwrap_or_else(|| parse_quote!(#bombay::ports::identity::PrincipalAid));
    for (call, key) in calls.iter().zip(keys.iter_mut()) {
        let context = call
            .params
            .iter()
            .position(|param| param.role == ParamRole::Context);
        if key.is_none()
            && let Some(position) = context
        {
            *key = Some(FlowKey {
                ty: principal.clone(),
                span: call.method.sig.ident.span(),
                source: KeySource::Caller(position),
            });
        }
    }
    keys.iter().any(Option::is_some).then_some(principal)
}

/// Whether a formed batch of `call` always yields its key. The type of a batch
/// admits an empty request list, so only a key equal to its partition does.
fn batch_names_key(call: &CallMethod<'_>, key: &FlowKey<'_>) -> bool {
    match (&call.batch, &key.source) {
        (Some(batch), KeySource::Request { path }) => same_function(path, batch.select.as_ref()),
        _ => true,
    }
}

fn coverage(calls: &[CallMethod<'_>], keys: &[Option<FlowKey<'_>>]) -> FlowCoverage {
    let every = calls
        .iter()
        .zip(keys)
        .all(|(call, key)| key.as_ref().is_some_and(|key| batch_names_key(call, key)));
    if every {
        FlowCoverage::Every
    } else {
        FlowCoverage::Some
    }
}

/// The `match` arms that read the key of one method's calls.
fn flow_arms(
    call: &CallMethod<'_>,
    key: Option<&FlowKey<'_>>,
    coverage: FlowCoverage,
) -> TokenStream2 {
    let Some(FlowKey { ty, source, .. }) = key else {
        return call.arm(&quote!(::core::option::Option::None));
    };
    let name = &call.method.sig.ident;
    let conditions = &call.conditions;
    let read = Ident::new("__bombay_keyed", Span::mixed_site());
    let at = |position: usize| {
        let skipped = (0..position).map(|_| quote!(_,));
        quote!(#(#skipped)* #read, ..)
    };
    let (fields, value) = match source {
        KeySource::Parameter(position) => (
            at(*position),
            quote!(<#ty as ::core::clone::Clone>::clone(#read)),
        ),
        KeySource::Caller(position) => (
            at(*position),
            quote!(::core::clone::Clone::clone(#read.caller_id())),
        ),
        KeySource::Function {
            path,
            argument: Some(position),
        } => (at(*position), quote!(#path(#read))),
        KeySource::Function {
            path,
            argument: None,
        } => (quote!(..), quote!(#path())),
        KeySource::Request { path } => (quote!(#read), quote!(#path(#read.request()))),
    };
    let value = coverage.keyed(&value);
    let batch = match (&call.batch, source) {
        (Some(batch), KeySource::Request { path }) => {
            let value = if same_function(path, batch.select.as_ref()) {
                coverage.keyed(&quote!(::core::clone::Clone::clone(&#read.partition)))
            } else {
                quote!(#read.items.first().map(|item| #path(item.request())))
            };
            Some(quote! {
                #(#conditions)*
                __BombayCall::__BombayBatch(#read) => #value,
            })
        }
        _ => None,
    };
    quote! {
        #(#conditions)*
        __BombayCall::#name(#fields) => #value,
        #batch
    }
}

/// The `FlowCalls` impl of an actor whose calls name their flow, or nothing.
pub(crate) fn flow_calls(
    calls: &[CallMethod<'_>],
    items: &[ImplItem],
    actor: &Type,
    bombay: &TokenStream2,
    generics: &ActorGenerics,
) -> Result<Option<TokenStream2>> {
    let mut keys = calls
        .iter()
        .map(|call| declared_key(call, items, actor))
        .collect::<Result<Vec<_>>>()?;
    let declared = shared_key_type(&keys)?;
    let Some(key) = key_by_caller(calls, &mut keys, declared, bombay) else {
        return Ok(None);
    };
    let coverage = coverage(calls, &keys);
    let arms = calls
        .iter()
        .zip(&keys)
        .map(|(call, key)| flow_arms(call, key.as_ref(), coverage));
    let phantom = borrowed_phantom_arm(generics);
    let flow = coverage.flow_type(&key);
    let mut bounded = generics.generics.clone();
    if generics.mentions(&key) {
        bounded.make_where_clause().predicates.push(parse_quote! {
            #key: ::core::clone::Clone
                + ::core::cmp::Eq
                + ::core::hash::Hash
                + ::core::marker::Send
                + 'static
        });
    }
    let (impl_generics, _, where_clause) = bounded.split_for_impl();
    Ok(Some(quote! {
        impl #impl_generics #bombay::FlowCalls for #actor #where_clause {
            type Flow = #flow;

            #[allow(
                clippy::match_same_arms,
                reason = "one generated arm per actor method names its flow"
            )]
            fn flow(call: &#bombay::MessageOf<Self>) -> Self::Flow {
                match call {
                    #(#arms)*
                    #phantom
                }
            }
        }
    }))
}
