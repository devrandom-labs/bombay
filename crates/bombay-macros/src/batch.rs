//! `#[bombay(batch)]` methods: one caller submits one request, one turn answers many.

use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::quote;
use syn::{
    Error, ExprPath, FnArg, GenericArgument, Ident, ImplItemFn, PathArguments, Result, ReturnType,
    Type,
};

use crate::attributes::{BatchAttr, ExtractedMethodMeta};
use crate::generics::ActorGenerics;
use crate::method::{
    ASYNC_RECEIVER, AnswerShape, CallMethod, MethodParam, MethodPermission, ParamRole, conditions,
    deferred_answer, is_shared_receiver, is_unit, method_mutability, owned, without_self,
};

/// The types of a `#[bombay(batch)]` method, whose one parameter is
/// `Batch<Partition, BatchedCall<Request, Output>>`.
pub(crate) struct BatchCall {
    /// The authored `Batch<..>`.
    pub(crate) batch: Type,
    /// The authored `BatchedCall<..>`.
    pub(crate) item: Type,
    pub(crate) partition: Type,
    /// `batch = path`: reads one request's partition.
    pub(crate) select: Option<ExprPath>,
}

const BATCH_SIGNATURE: &str = "`#[bombay(batch)]` applies to a `&self`, `&mut self` or `async` `&self` method whose one parameter is `Batch<Partition, BatchedCall<Request, Output>>`";

const ASYNC_OUTPUT: &str =
    "an async `#[bombay(batch)]` method returns `()`; answer each caller with `BatchedCall::reply`";

/// How a batch method answers: as an effect on a clone of the actor when it is
/// `async`, else within its turn.
fn batch_shape(method: &ImplItemFn) -> Result<AnswerShape> {
    let Some(asyncness) = &method.sig.asyncness else {
        return Ok(AnswerShape::Deferred);
    };
    if !is_shared_receiver(method) {
        return Err(Error::new_spanned(asyncness, ASYNC_RECEIVER));
    }
    match &method.sig.output {
        ReturnType::Type(_, output) if !is_unit(output) => {
            Err(Error::new_spanned(output, ASYNC_OUTPUT))
        }
        ReturnType::Default | ReturnType::Type(..) => Ok(AnswerShape::Effect),
    }
}

/// The two type arguments of `ty` when its last segment is `name`.
fn type_pair<'a>(ty: &'a Type, name: &str) -> Option<[&'a Type; 2]> {
    let Type::Path(path) = ty else {
        return None;
    };
    let segment = path.path.segments.last()?;
    let PathArguments::AngleBracketed(generic) = &segment.arguments else {
        return None;
    };
    let mut arguments = generic.args.iter();
    match (arguments.next()?, arguments.next()?, arguments.next()) {
        (GenericArgument::Type(first), GenericArgument::Type(second), None)
            if segment.ident == name =>
        {
            Some([first, second])
        }
        _ => None,
    }
}

/// One caller of a batch method passes one request and awaits its own output.
struct BatchSignature {
    call: BatchCall,
    request: Type,
    output: Type,
}

fn batch_signature(
    method: &ImplItemFn,
    actor: &Type,
    meta: &ExtractedMethodMeta,
    attr: &BatchAttr,
) -> Result<BatchSignature> {
    let refused = || Error::new(attr.span, BATCH_SIGNATURE);
    if method.sig.inputs.len() != 2 || meta.param_attrs.iter().any(|attrs| attrs.span().is_some()) {
        return Err(refused());
    }
    let Some(FnArg::Typed(argument)) = method.sig.inputs.last() else {
        return Err(refused());
    };
    owned(&argument.ty)?;
    let batch = without_self(&argument.ty, actor);
    let [partition, item] = type_pair(&batch, "Batch").ok_or_else(refused)?;
    let [request, output] = type_pair(item, "BatchedCall").ok_or_else(refused)?;
    if attr.select.is_none() && !is_unit(partition) {
        return Err(Error::new(
            attr.span,
            "name how a request selects its partition: `batch = Self::partition` with `fn partition(request: &Request) -> Partition`",
        ));
    }
    let (partition, item, request, output) = (
        partition.clone(),
        item.clone(),
        request.clone(),
        output.clone(),
    );
    Ok(BatchSignature {
        call: BatchCall {
            batch,
            item,
            partition,
            select: attr.select.clone(),
        },
        request,
        output,
    })
}

/// The call of a `#[bombay(batch)]` method: one request, answered through its
/// own `BatchedCall`.
pub(crate) fn batch_method<'a>(
    method: &'a ImplItemFn,
    actor: &Type,
    meta: &ExtractedMethodMeta,
    attr: &BatchAttr,
) -> Result<CallMethod<'a>> {
    let BatchSignature {
        call,
        request,
        output,
    } = batch_signature(method, actor, meta, attr)?;
    let shape = batch_shape(method)?;
    let permission = meta.attrs.permission.unwrap_or(MethodPermission::Send);
    let mutability = method_mutability(method, permission, meta.attrs.mutability)?;
    Ok(CallMethod {
        method,
        conditions: conditions(method),
        params: vec![MethodParam {
            ident: Ident::new("request", Span::mixed_site()),
            ty: request,
            role: ParamRole::WireArgument,
            span_attr: None,
            flow_key: None,
        }],
        shape,
        output,
        permission,
        mutability,
        priority: meta.attrs.priority.unwrap_or_default(),
        stash: meta.attrs.stash,
        flow_key: meta.attrs.flow_key.clone(),
        batch: Some(call),
    })
}

/// A pool batches the requests of one method.
pub(crate) fn reject_second_batch(calls: &[CallMethod<'_>]) -> Result<()> {
    calls
        .iter()
        .filter(|call| call.batch.is_some())
        .nth(1)
        .map_or(Ok(()), |second| {
            Err(Error::new_spanned(
                &second.method.sig.ident,
                "an actor has at most one `#[bombay(batch)]` method",
            ))
        })
}

/// The `RegisteredActor::DISPATCH` of an actor with a batch method.
pub(crate) fn batch_dispatch(
    calls: &[CallMethod<'_>],
    bombay: &TokenStream2,
) -> Option<TokenStream2> {
    let call = calls.iter().find(|call| call.batch.is_some())?;
    let conditions = &call.conditions;
    Some(quote! {
        #(#conditions)*
        const DISPATCH: #bombay::CallDispatch = #bombay::CallDispatch::Batched;
    })
}

/// The `MethodCalls::answer` arms of a batch method.
///
/// The batcher in front of the pool turns requests into batches. A request
/// that reached the actor without one is dropped, which answers its caller as
/// unanswered.
pub(crate) fn batch_arms(
    call: &CallMethod<'_>,
    actor: &Type,
    bombay: &TokenStream2,
) -> TokenStream2 {
    let name = &call.method.sig.ident;
    let conditions = &call.conditions;
    let taken = Ident::new("__bombay_batch", Span::mixed_site());
    let body = if call.shape == AnswerShape::Effect {
        let this = Ident::new("__bombay_this", Span::mixed_site());
        // The effect keeps the worker, and with it the batch's partition,
        // until the method returned.
        quote! {
            let #this = <#actor as ::core::clone::Clone>::clone(self);
            #bombay::ActorAnswer::effect(async move {
                <#actor>::#name(&#this, #taken).await;
            })
        }
    } else {
        deferred_answer(
            &quote!(<#actor>::#name(self, #taken)),
            call.mutability,
            bombay,
        )
    };
    quote! {
        #(#conditions)*
        __BombayCall::#name(#taken) => {
            #bombay::IntoMethodAnswer::into_method_answer(::core::mem::drop(#taken))
        }
        #(#conditions)*
        __BombayCall::__BombayBatch(#taken) => { #body }
    }
}

/// What the batcher and the pool of an actor with a batch method need: the
/// partition of a request, and the calls that carry a request and a batch.
pub(crate) fn batch_items(
    call: &CallMethod<'_>,
    actor: &Type,
    bombay: &TokenStream2,
    generics: &ActorGenerics,
) -> Option<TokenStream2> {
    let BatchCall {
        batch,
        item,
        partition,
        select,
    } = call.batch.as_ref()?;
    let (impl_generics, ty_generics, where_clause) = generics.generics.split_for_impl();
    let name = &call.method.sig.ident;
    let conditions = &call.conditions;
    let selected = select
        .as_ref()
        .map(|select| quote!(#select(item.request())));
    let unused = select.is_none().then(|| {
        quote! {
            #[allow(unused_variables, reason = "every request joins the one partition")]
        }
    });
    Some(quote! {
        #(#conditions)*
        impl #impl_generics #bombay::BatchCalls for #actor #where_clause {
            type Item = #item;
            type Partition = #partition;

            #unused
            fn partition(item: &Self::Item) -> Self::Partition {
                #selected
            }
        }

        #(#conditions)*
        impl #impl_generics ::core::convert::From<#batch> for __BombayCall #ty_generics #where_clause {
            fn from(batch: #batch) -> Self {
                Self::__BombayBatch(batch)
            }
        }

        #(#conditions)*
        impl #impl_generics ::core::convert::TryFrom<__BombayCall #ty_generics> for #item #where_clause {
            type Error = __BombayCall #ty_generics;

            fn try_from(
                call: __BombayCall #ty_generics,
            ) -> ::core::result::Result<Self, Self::Error> {
                match call {
                    __BombayCall::#name(item) => ::core::result::Result::Ok(item),
                    #[allow(
                        unreachable_patterns,
                        reason = "an actor may have no other method"
                    )]
                    other => ::core::result::Result::Err(other),
                }
            }
        }
    })
}
