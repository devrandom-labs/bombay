//! The impl-level `#[bombay(stash_unless = ..., stash_limit = ...)]` entries
//! and the behavior stack they select.

use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::quote;
use syn::meta::ParseNestedMeta;
use syn::{Attribute, Error, ExprPath, Ident, ItemImpl, LitInt, Result, Type};

use crate::attributes::StashRole;
use crate::generics::ActorGenerics;
use crate::method::{AnswerShape, CallMethod, borrowed_phantom_arm, is_shared_receiver};

const EXPECTED: &str =
    "expected `stash_unless = <path to fn(&Self) -> bool>` or `stash_limit = <count>`";

/// A stash in front of an actor: which predicate opens it, and how many calls
/// it holds.
pub(crate) struct Stash {
    ready: ExprPath,
    /// Absent, the stash holds as many calls as a mailbox of default capacity.
    limit: Option<LitInt>,
}

#[derive(Default)]
struct StashAttrs {
    ready: Option<ExprPath>,
    limit: Option<LitInt>,
}

impl StashAttrs {
    fn parse(&mut self, attr: &Attribute) -> Result<()> {
        let mut entries = 0_usize;
        attr.parse_nested_meta(|meta| {
            entries += 1;
            if meta.path.is_ident("stash_unless") {
                parse_once(&mut self.ready, &meta)
            } else if meta.path.is_ident("stash_limit") {
                parse_once(&mut self.limit, &meta)
            } else {
                Err(meta.error(format!(
                    "unknown `#[bombay(...)]` attribute on an actor impl; {EXPECTED}"
                )))
            }
        })?;
        if entries == 0 {
            return Err(Error::new_spanned(
                attr,
                format!("empty `#[bombay(...)]` attribute on an actor impl; {EXPECTED}"),
            ));
        }
        Ok(())
    }
}

fn parse_once<Value: syn::parse::Parse>(
    entry: &mut Option<Value>,
    meta: &ParseNestedMeta<'_>,
) -> Result<()> {
    if entry.is_some() {
        return Err(meta.error("duplicate entry in `#[bombay(...)]` on an actor impl"));
    }
    *entry = Some(meta.value()?.parse()?);
    Ok(())
}

/// Take the impl-level `#[bombay(...)]` attributes off `implementation`.
pub(crate) fn extract_stash(implementation: &mut ItemImpl) -> Result<Option<Stash>> {
    let mut attrs = StashAttrs::default();
    for attr in implementation
        .attrs
        .iter()
        .filter(|attr| attr.path().is_ident("bombay"))
    {
        attrs.parse(attr)?;
    }
    implementation
        .attrs
        .retain(|attr| !attr.path().is_ident("bombay"));
    match attrs {
        StashAttrs {
            ready: Some(ready),
            limit,
        } => {
            if let Some(limit) = &limit {
                limit.base10_parse::<usize>()?;
            }
            Ok(Some(Stash { ready, limit }))
        }
        StashAttrs {
            ready: None,
            limit: Some(limit),
        } => Err(Error::new_spanned(
            limit,
            "`stash_limit` bounds a stash; add `stash_unless = <path to fn(&Self) -> bool>`",
        )),
        StashAttrs {
            ready: None,
            limit: None,
        } => Ok(None),
    }
}

const RELEASE_SHAPE: &str = "`#[bombay(unstash_all)]` replays the held calls as its turn ends, so the method must make the actor ready within that turn: write a synchronous `&mut self` method that returns its value, without `ReplyHandle`, `ActorAnswer` or `batch`";

/// Whether `call` can change the state that holds calls back before its turn
/// ends.
fn readies_within_turn(call: &CallMethod<'_>) -> bool {
    call.shape == AnswerShape::Immediate && !is_shared_receiver(call.method)
}

/// Refuse a stash nothing releases, a release or a bypass of no stash, and a
/// release whose turn ends before the actor is ready.
pub(crate) fn validate_stash(stash: Option<&Stash>, calls: &[CallMethod<'_>]) -> Result<()> {
    let release = calls.iter().find(|call| call.stash == StashRole::Release);
    let bypass = calls.iter().find(|call| call.stash == StashRole::Bypass);
    if let (None, Some(call)) = (stash, bypass) {
        return Err(Error::new_spanned(
            &call.method.sig.ident,
            "`#[bombay(bypass_stash)]` runs a call past a stash; add `#[bombay(stash_unless = ...)]` to the impl",
        ));
    }
    match (stash, release) {
        (Some(stash), None) => Err(Error::new_spanned(
            &stash.ready,
            "nothing releases this stash; mark the method that makes the actor ready with `#[bombay(unstash_all)]`",
        )),
        (None, Some(call)) => Err(Error::new_spanned(
            &call.method.sig.ident,
            "`#[bombay(unstash_all)]` releases a stash; add `#[bombay(stash_unless = ...)]` to the impl",
        )),
        (Some(_), Some(_)) => calls
            .iter()
            .find(|call| call.stash == StashRole::Release && !readies_within_turn(call))
            .map_or(Ok(()), |call| {
                Err(Error::new_spanned(&call.method.sig.ident, RELEASE_SHAPE))
            }),
        (None, None) => Ok(()),
    }
}

/// The behavior stack one method actor runs as, and how its state enters it.
pub(crate) struct BehaviorStack {
    pub(crate) ty: TokenStream2,
    /// The body that turns `self` into the stack.
    pub(crate) value: TokenStream2,
}

pub(crate) fn behavior_stack(
    stash: Option<&Stash>,
    calls: &[CallMethod<'_>],
    actor: &Type,
    bombay: &TokenStream2,
    generics: &ActorGenerics,
) -> BehaviorStack {
    let Some(Stash { ready, limit }) = stash else {
        return BehaviorStack {
            ty: quote!(#bombay::prelude::StopOnShutdown<#bombay::MethodActor<#actor>>),
            value: quote!(#bombay::prelude::StopOnShutdown::new(#bombay::MethodActor::new(self))),
        };
    };
    let limit = limit.as_ref().map_or_else(
        || quote!(::core::option::Option::None),
        |limit| quote!(::core::option::Option::Some(#limit)),
    );
    let held = Ident::new("__bombay_actor", Span::mixed_site());
    let call = Ident::new("__bombay_call", Span::mixed_site());
    let route = Ident::new("__bombay_route", Span::mixed_site());
    let (_, ty_generics, _) = generics.generics.split_for_impl();
    let arms = calls.iter().map(|method| {
        method.arm(&match method.stash {
            StashRole::Release => quote!(#bombay::StashRoute::Release),
            StashRole::Bypass => quote!(#bombay::StashRoute::Deliver),
            StashRole::Hold => quote! {
                if #ready(#held.state()) {
                    #bombay::StashRoute::Deliver
                } else {
                    #bombay::StashRoute::Stash
                }
            },
        })
    });
    let phantom = borrowed_phantom_arm(generics);
    BehaviorStack {
        ty: quote! {
            #bombay::prelude::StopOnShutdown<#bombay::StashingActor<#actor>>
        },
        value: quote! {
            #[allow(
                clippy::match_same_arms,
                reason = "one generated arm per actor method names its stash route"
            )]
            let #route = |#held: &#bombay::MethodActor<#actor>, #call: &__BombayCall #ty_generics| {
                match #call {
                    #(#arms)*
                    #phantom
                }
            };
            #bombay::prelude::StopOnShutdown::new(
                #bombay::StashingActor::new(self, #limit, #route),
            )
        },
    }
}
