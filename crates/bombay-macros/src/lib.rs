//! The `#[bombay::actor]` projection from an ordinary `impl` to a Bombay actor,
//! and the `#[bombay::main]` and `#[bombay::test]` entrypoints.

#![cfg_attr(not(test), deny(clippy::unreachable))]

mod attributes;
mod batch;
mod client;
mod entrypoint;
mod flow;
mod generics;
mod method;
mod remote;
mod stash;

use proc_macro::TokenStream;
use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::{
    Error, FnArg, Ident, ImplItem, ItemFn, ItemImpl, LitStr, Result, Token, Type, Visibility,
    braced, parse_macro_input, parse_quote,
};

use attributes::{CallPriority, extract_method_meta, reject_bombay_attrs};
use batch::{batch_dispatch, reject_second_batch};
use client::{ClientNames, client};
use entrypoint::{Entrypoint, EntrypointRuntime, expand_entrypoint};
use flow::flow_calls;
use generics::ActorGenerics;
use method::{call_method, call_type};
use remote::{RemoteWireMode, remote_actor};
use stash::{BehaviorStack, Stash, behavior_stack, extract_stash, validate_stash};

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
        return Ok(quote!(::bombay));
    }
    match crate_name("bombay-rs") {
        Ok(found) => Ok(crate_path(found)),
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

/// `remote` or `remote = "protocol"` (+ optional `wire = "json" | "binary"`).
pub(crate) struct RemoteArg {
    pub(crate) key: Ident,
    pub(crate) protocol: Option<LitStr>,
    pub(crate) wire: RemoteWireMode,
}

impl ActorArgs {
    const fn is_empty(&self) -> bool {
        self.message.is_none() && self.forwarded.is_empty()
    }
}

fn parse_wire_mode(input: ParseStream<'_>) -> Result<RemoteWireMode> {
    let literal: LitStr = input.parse()?;
    match literal.value().as_str() {
        "json" => Ok(RemoteWireMode::Json),
        "binary" => Ok(RemoteWireMode::Binary),
        _ => Err(Error::new_spanned(
            literal,
            "unknown wire encoding; expected `\"json\"` or `\"binary\"`",
        )),
    }
}

fn parse_forwarded_arg(
    key: &Ident,
    key_name: &str,
    input: ParseStream<'_>,
) -> Result<TokenStream2> {
    match key_name {
        "error" => {
            let ty: Type = input.parse()?;
            Ok(quote!(error = #ty))
        }
        "sends" => {
            let visibility: Visibility = input.parse()?;
            if input.peek(syn::token::Brace) {
                let content;
                braced!(content in input);
                let fields: TokenStream2 = content.parse()?;
                Ok(quote!(sends = #visibility { #fields }))
            } else {
                if !matches!(visibility, Visibility::Inherited) {
                    return Err(input.error("send-product visibility requires named lanes"));
                }
                let ty: Type = input.parse()?;
                Ok(quote!(sends = #ty))
            }
        }
        "births" => {
            if input.peek(syn::token::Brace) {
                let content;
                braced!(content in input);
                let fields: TokenStream2 = content.parse()?;
                Ok(quote!(births = { #fields }))
            } else {
                let ty: Type = input.parse()?;
                Ok(quote!(births = #ty))
            }
        }
        "creation_settlements" => {
            let disposition: Ident = input.parse()?;
            Ok(quote!(creation_settlements = #disposition))
        }
        "addr" => Err(Error::new_spanned(
            key,
            "Bombay infers the actor address; remove `addr`",
        )),
        _ => Err(Error::new_spanned(key, "unknown actor argument")),
    }
}

fn consume_arg_separator(input: ParseStream<'_>) -> Result<()> {
    if input.peek(Token![,]) {
        input.parse::<Token![,]>()?;
        Ok(())
    } else if !input.is_empty() {
        Err(input.error("expected `,` between actor arguments"))
    } else {
        Ok(())
    }
}

impl Parse for ActorArgs {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        let mut message = None;
        let mut forwarded = Vec::new();
        let mut remote_key: Option<(Ident, Option<LitStr>)> = None;
        let mut wire_arg: Option<(Ident, RemoteWireMode)> = None;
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
                remote_key = Some((key, protocol));
                consume_arg_separator(input)?;
                continue;
            }
            input.parse::<Token![=]>()?;

            match key_name.as_str() {
                "wire" => wire_arg = Some((key, parse_wire_mode(input)?)),
                "message" => message = Some(input.parse()?),
                other => forwarded.push(parse_forwarded_arg(&key, other, input)?),
            }
            consume_arg_separator(input)?;
        }

        if let Some((wire_ident, _mode)) = &wire_arg
            && remote_key.is_none()
        {
            return Err(Error::new_spanned(
                wire_ident,
                "`wire` requires `#[bombay::actor(remote)]`",
            ));
        }
        let remote = remote_key.map(|(key, protocol)| RemoteArg {
            key,
            protocol,
            wire: wire_arg.map_or(RemoteWireMode::Json, |(_ident, mode)| mode),
        });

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
/// Every `&self` and `&mut self` method becomes one call. One actor runs one
/// turn at a time, in mailbox order: an `async fn(&self, ...)` method runs
/// after its turn's fold, on a clone of the actor (`Self: Clone + Sync`), and
/// the actor reads its next call only once that future ends. An actor that
/// awaits a call to itself, or to an actor awaiting it, therefore never
/// answers; run concurrent I/O on `.workers(n)`. Under `remote`, an
/// `async fn` is `Mutating` unless marked `#[bombay(read_only)]`, and a
/// synchronous `&self` method is `ReadOnly` unless marked
/// `#[bombay(mutating)]`.
///
/// # Holding the turn
///
/// An `async fn(&self, ...)` method holds the actor until it returns, exactly
/// as `ReplyHandle::respond_async` and `Answer::then` do: the actor serves no
/// other call meanwhile, not even a high-priority one, and a pooled actor's
/// worker stays busy. For work the actor should not wait for, write a
/// synchronous method that returns `ActorAnswer::pipe(future, on_outcome)`:
/// the turn ends at once and the outcome comes back as a later message.
///
/// # Method attributes
///
/// - `#[bombay(priority = "high")]` sends the method's calls through the
///   mailbox's high lane. Calls of one sender keep their order within one
///   priority; a high call may overtake an earlier normal one.
/// - `#[bombay(batch)]` marks the one method that takes
///   `Batch<Partition, BatchedCall<Request, Output>>`. Its client method takes
///   one `Request` and returns that request's own `Output`. Unless `Partition`
///   is `()`, write `batch = Self::partition` to name the
///   `fn(&Request) -> Partition` that selects it. An `async fn(&self, batch)`
///   keeps its worker, and its partition's next batch, waiting until it returns.
/// - `#[bombay(unstash_all)]` marks a synchronous `&mut self` method that makes
///   the actor ready: its call runs first, then every held call in arrival
///   order. A call the actor is still not ready for stays held.
/// - `#[bombay(bypass_stash)]` marks a method that runs at once even while the
///   stash holds calls, and leaves them held.
///
/// # Naming the flow of a call
///
/// `#[bombay(flow_key)]` on one parameter names the flow a call belongs to: a
/// tenant, a session, a user. `#[bombay(flow_key = Self::tenant)]` on a method
/// reads it with `fn tenant(request: &Request) -> Tenant`, an associated
/// function of the same `impl`, from the method's one argument. The actor then
/// implements `bombay::FlowCalls`, which `.fair()` and `.rate_limited(policy)`
/// use. All keys of one actor have one type, written the same way. When some
/// methods have no key, the flow is an `Option` and those calls share `None`.
///
/// A `remote` actor that marks no other key names the flow of each method
/// with a `CallContext` after its verified caller, a `PrincipalAid`.
///
/// # Holding calls until the actor is ready
///
/// `#[bombay(stash_unless = Self::is_open)]` below `#[bombay::actor]` holds
/// every call that arrives while `fn is_open(&self) -> bool` is false, until an
/// `unstash_all` method ran. `stash_limit = N` bounds the held calls; it
/// defaults to 1,024, the default mailbox capacity, and a call beyond it fails with
/// `LocalCallError::StashFull`.
///
/// # Generics
///
/// The `impl` may declare type and const parameters, never lifetimes. A
/// `remote` actor keeps its wire arguments, route keys and outputs concrete
/// and implements its protocol for every type argument, so a caller-only node
/// names `struct Directory<S = ()>` as `Directory`: put the bounds its methods
/// need on the `impl`, not on the struct.
#[proc_macro_attribute]
pub fn actor(arguments: TokenStream, item: TokenStream) -> TokenStream {
    let arguments = parse_macro_input!(arguments as ActorArgs);
    let implementation = parse_macro_input!(item as ItemImpl);
    expand_actor(arguments, implementation)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

/// Run an `async fn main` on Bombay's host runtime.
///
/// Without arguments it uses `RuntimeConfig::standard()`, one worker thread per
/// core. `worker_threads = N` sets a constant count, which must not be zero;
/// `current_thread` polls everything on the main thread. For other settings
/// call `bombay::run_with` from an ordinary `main`.
#[proc_macro_attribute]
pub fn main(arguments: TokenStream, item: TokenStream) -> TokenStream {
    let runtime = parse_macro_input!(arguments as EntrypointRuntime);
    let function = parse_macro_input!(item as ItemFn);
    entrypoint(Entrypoint::Main, &runtime, function)
}

/// Run an `async fn` test on Bombay's host runtime.
///
/// Without arguments it uses `RuntimeConfig::current_thread()`. It takes the
/// arguments of [`macro@main`]. Do not add `#[test]`; this attribute does.
#[proc_macro_attribute]
pub fn test(arguments: TokenStream, item: TokenStream) -> TokenStream {
    let runtime = parse_macro_input!(arguments as EntrypointRuntime);
    let function = parse_macro_input!(item as ItemFn);
    entrypoint(Entrypoint::Test, &runtime, function)
}

fn entrypoint(
    entrypoint: Entrypoint,
    runtime: &EntrypointRuntime,
    function: ItemFn,
) -> TokenStream {
    bombay_crate()
        .and_then(|bombay| expand_entrypoint(entrypoint, runtime, function, &bombay))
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
    let stash = extract_stash(&mut implementation)?;
    if !defines_receive && arguments.is_empty() {
        return expand_method_calls(
            &mut implementation,
            arguments.remote.as_ref(),
            stash.as_ref(),
            &bombay,
        );
    }
    if let Some(remote) = &arguments.remote {
        return Err(Error::new_spanned(
            &remote.key,
            "`remote` applies to a method actor; remove `receive` and the other actor arguments",
        ));
    }
    if stash.is_some() {
        return Err(Error::new_spanned(
            &implementation.self_ty,
            "`stash_unless` holds the calls of a method actor; compose a raw behavior with `ActorExt::with_stash`",
        ));
    }
    reject_bombay_attrs(
        &implementation.items,
        "`#[bombay(...)]` attributes apply only to `&self` or `&mut self` methods of a method actor",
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
    let receive = implementation.items.iter_mut().find_map(|item| match item {
        ImplItem::Fn(method) if method.sig.ident == "receive" => Some(method),
        _ => None,
    });

    if let Some(receive) = receive {
        if arguments.message.is_some() {
            return Err(Error::new_spanned(
                receive,
                "`message` is inferred from `receive`; remove the actor argument",
            ));
        }
        let mut inputs = receive.sig.inputs.iter().skip(1);
        let (sender, message) = match (inputs.next(), inputs.next(), inputs.next()) {
            (Some(message), None, _) => (None, message),
            (Some(sender), Some(message), None) => (Some(sender), message),
            (None, ..) | (Some(_), Some(_), Some(_)) => {
                return Err(Error::new_spanned(
                    &receive.sig,
                    "receive must accept &mut self and message, with an optional sender",
                ));
            }
        };
        let message = typed_argument(message, "message requires an explicit type")?;
        let sender = sender
            .map(|sender| typed_argument(sender, "sender requires an explicit address type"))
            .transpose()?;
        let addr = sender.unwrap_or_else(|| {
            receive
                .sig
                .inputs
                .insert(1, parse_quote!(_: #bombay::MailAddr));
            parse_quote!(#bombay::MailAddr)
        });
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

fn expand_method_calls(
    implementation: &mut ItemImpl,
    remote: Option<&RemoteArg>,
    stash: Option<&Stash>,
    bombay: &TokenStream2,
) -> Result<TokenStream2> {
    let mut generics = ActorGenerics::new(&implementation.generics)?;
    let is_remote = remote.is_some();
    let metas = extract_method_meta(&mut implementation.items, is_remote)?;
    let actor = &implementation.self_ty;
    let calls = implementation
        .items
        .iter()
        .zip(metas)
        .filter_map(|(item, meta)| match (item, meta) {
            (ImplItem::Fn(method), Some(meta)) => {
                call_method(method, actor, &meta, is_remote).transpose()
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
    reject_second_batch(&calls)?;
    validate_stash(stash, &calls)?;
    generics.bind(actor, &calls);
    let (impl_generics, ty_generics, where_clause) = generics.generics.split_for_impl();
    let reply = Ident::new("__bombay_reply_token", Span::mixed_site());
    let call_type = call_type(&calls, actor, bombay, &reply, &generics);
    let flows = flow_calls(&calls, &implementation.items, actor, bombay, &generics)?;
    let names = ClientNames::new(implementation);
    let client = client(&calls, actor, bombay, &names, &generics);
    let local_client = names.local();
    let remote = remote
        .map(|remote| remote_actor(&calls, implementation, remote, bombay, &names, &generics))
        .transpose()?;
    // A trait default says the same for an actor without a high-priority method.
    let lanes = calls
        .iter()
        .any(|call| call.priority == CallPriority::High)
        .then(|| {
            quote! {
                const MAILBOX_LANES: #bombay::CallLanes =
                    <Self as #bombay::MethodCalls>::LANES;

                fn message_priority(
                    message: &#bombay::MessageOf<Self>,
                ) -> #bombay::UserPriority {
                    <Self as #bombay::MethodCalls>::priority(message)
                }
            }
        });
    let dispatch = batch_dispatch(&calls, bombay);
    let BehaviorStack { ty, value } = behavior_stack(stash, &calls, actor, bombay, &generics);

    Ok(quote! {
        #[allow(
            clippy::needless_pass_by_value,
            clippy::unused_self,
            reason = "method actors require &self/&mut self and owned 'static message parameters"
        )]
        #implementation

        const _: () = {
            #call_type
            #client
            #remote
            #flows

            impl #impl_generics #bombay::RegisteredActor for #actor #where_clause {
                type Behavior = #ty;
                type Client = #local_client #ty_generics;
                #lanes
                #dispatch

                fn into_behavior(self) -> Self::Behavior {
                    #value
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

#[cfg(test)]
mod tests {
    use quote::{ToTokens, quote};

    use super::method::without_self;
    use super::{
        ActorGenerics, FoundCrate, Ident, ItemImpl, RemoteArg, RemoteWireMode, Result, Span,
        TokenStream2, Type, crate_path, expand_method_calls, extract_stash, parse_quote,
    };

    fn json_remote() -> RemoteArg {
        RemoteArg {
            key: Ident::new("remote", Span::call_site()),
            protocol: None,
            wire: RemoteWireMode::Json,
        }
    }

    fn expand(mut implementation: ItemImpl, remote: Option<&RemoteArg>) -> Result<TokenStream2> {
        let bombay = crate_path(FoundCrate::Name("bombay_rs".to_owned()));
        let stash = extract_stash(&mut implementation)?;
        expand_method_calls(&mut implementation, remote, stash.as_ref(), &bombay)
    }

    fn rejection(implementation: ItemImpl, remote: Option<&RemoteArg>) -> String {
        expand(implementation, remote)
            .expect_err("the method actor must be rejected")
            .to_string()
    }

    fn expansion(implementation: ItemImpl, remote: Option<&RemoteArg>) -> String {
        expand(implementation, remote)
            .expect("the method actor expands")
            .to_string()
    }

    #[test]
    fn lifetime_parameters_are_rejected_and_type_and_const_parameters_expand() {
        assert_eq!(
            rejection(
                parse_quote! { impl<'a> Named<'a> { fn len(&self) -> usize { 0 } } },
                None
            ),
            "a method-call actor must be 'static; remove lifetime parameters"
        );
        let expanded = expansion(
            parse_quote! {
                impl<S: Store, const N: usize> Directory<S, N> {
                    fn get(&self, key: S::Key) -> u64 { 0 }
                }
            },
            None,
        );
        assert!(expanded.contains("pub enum __BombayCall < S : Store , const N : usize >"));
        assert!(expanded.contains("__BombayPhantom (:: core :: convert :: Infallible , :: core :: marker :: PhantomData < fn () -> (:: core :: marker :: PhantomData < S > ,) > ,)"));
        assert!(expanded.contains("S : 'static"));
        assert!(expanded.contains("S :: Key : :: core :: marker :: Send + 'static"));
        assert!(expanded.contains("Directory < S , N > : :: core :: marker :: Send + 'static"));
    }

    #[test]
    fn async_methods_require_shared_receivers_and_direct_outputs() {
        assert_eq!(
            rejection(
                parse_quote! { impl Store { async fn put(&mut self) -> u64 { 0 } } },
                None
            ),
            "async actor methods require &self (with Self: Clone + Sync) so the synchronous actor fold never borrows &mut self across .await; take a trailing ReplyHandle<T> and return reply.respond_async(...) to mutate &mut self first"
        );
        assert_eq!(
            rejection(
                parse_quote! { impl Store { async fn get(&self, reply: ReplyHandle<u64>) {} } },
                None,
            ),
            "async actor methods return their output directly; remove ReplyHandle<T> or remove async"
        );
        let expanded = expansion(
            parse_quote! { impl<S: Store> Lookup<S> { async fn get(&self) -> u64 { 0 } } },
            None,
        );
        assert!(expanded.contains("respond_async"));
        assert!(
            expanded
                .contains("Lookup < S > : :: core :: clone :: Clone + :: core :: marker :: Sync")
        );
        let try_tell = expanded
            .split("impl < S : Store > LookupTryTellClient < S >")
            .nth(1)
            .expect("LookupTryTellClient methods emitted");
        assert!(
            !try_tell
                .split("TryTellCalls")
                .next()
                .unwrap_or_default()
                .contains("fn get")
        );
    }

    #[test]
    fn remote_wire_types_must_be_concrete_while_state_stays_generic() {
        let remote = json_remote();
        for implementation in [
            parse_quote! { impl<S: Store> Directory<S> { pub fn put(&mut self, value: S) {} } },
            parse_quote! { impl<S: Store> Directory<S> { pub fn get(&self) -> Vec<S> { Vec::new() } } },
            parse_quote! { impl<const N: usize> Directory<N> { pub fn get(&self) -> [u8; N] { [0; N] } } },
        ] {
            assert_eq!(
                rejection(implementation, Some(&remote)),
                "remote actor wire arguments and outputs must be concrete types so peers agree on one wire schema for this protocol; keep generic parameters for actor state and dependencies"
            );
        }
        let expanded = expansion(
            parse_quote! {
                impl<S: Store> Directory<S> where S: Clone {
                    pub fn get(&self, key: String) -> Option<u64> { None }
                }
            },
            Some(&remote),
        );
        assert!(
            expanded
                .contains("impl < S > :: bombay :: remote :: RemoteProtocol for Directory < S > {")
        );
        assert!(expanded.contains(
            "impl < S > :: bombay :: remote :: RemoteFanOutProtocol for Directory < S > {"
        ));
        assert!(expanded.contains("impl < S : Store > :: bombay :: remote :: RemoteActor for Directory < S > where S : Clone"));
        assert!(expanded.contains("< DirectoryClient < S > > :: get"));
    }

    #[test]
    fn relaxed_sized_bounds_reach_the_unbounded_protocol_impls() {
        let remote = json_remote();
        for implementation in [
            parse_quote! {
                impl<S: ?Sized + Store> Shared<S> { pub fn len(&self) -> u64 { 0 } }
            },
            parse_quote! {
                impl<S> Shared<S> where S: Store + ?Sized { pub fn len(&self) -> u64 { 0 } }
            },
        ] {
            let expanded = expansion(implementation, Some(&remote));
            assert!(expanded.contains(
                "impl < S : ? Sized > :: bombay :: remote :: RemoteProtocol for Shared < S > {"
            ));
            assert!(expanded.contains(
                "impl < S : ? Sized > :: bombay :: remote :: RemoteFanOutProtocol for Shared < S > {"
            ));
        }
    }

    #[test]
    fn only_a_leading_path_segment_or_const_expression_names_a_parameter() {
        let generics = ActorGenerics::new(&parse_quote!(<State, const N: usize>))
            .expect("type and const parameters are accepted");
        let mentioning: [Type; 14] = [
            parse_quote!(State),
            parse_quote!(State::Key),
            parse_quote!(<State as Store>::Key),
            parse_quote!(<u8 as Into<State>>::Output),
            parse_quote!(api::Page<State>),
            parse_quote!(Page<N>),
            parse_quote!(Page<{ N + 1 }>),
            parse_quote!([u8; N]),
            parse_quote!(&'static [State]),
            parse_quote!(*const State),
            parse_quote!((u8, State)),
            parse_quote!(fn(u8) -> State),
            parse_quote!(Box<dyn Fn(State) -> u8>),
            parse_quote!(Box<dyn Iterator<Item = State>>),
        ];
        for ty in &mentioning {
            assert!(generics.mentions(ty), "{}", quote!(#ty));
        }
        let concrete: [Type; 6] = [
            parse_quote!(api::State),
            parse_quote!(::State),
            parse_quote!(<u8 as api::State>::N),
            parse_quote!(Box<dyn Iterator<State = u8>>),
            parse_quote!(Vec<api::State>),
            parse_quote!([api::State; 4]),
        ];
        for ty in &concrete {
            assert!(!generics.mentions(ty), "{}", quote!(#ty));
        }
    }

    #[test]
    fn self_names_the_actor_behind_references_slices_and_pointers() {
        let actor: Type = parse_quote!(Node<S>);
        for (written, named) in [
            (parse_quote!(&'static Self), parse_quote!(&'static Node<S>)),
            (parse_quote!(Box<[Self]>), parse_quote!(Box<[Node<S>]>)),
            (parse_quote!(*const Self), parse_quote!(*const Node<S>)),
        ] {
            let (written, named): (Type, Type) = (written, named);
            assert_eq!(
                without_self(&written, &actor).to_token_stream().to_string(),
                named.to_token_stream().to_string()
            );
        }
    }

    #[test]
    fn read_only_and_mutating_select_remote_mutability_fail_closed_for_async() {
        let remote = json_remote();
        let expanded = expansion(
            parse_quote! {
                impl Ledger {
                    pub async fn audit(&self) -> u64 { 0 }
                    #[bombay(read_only)]
                    pub async fn balance(&self) -> u64 { 0 }
                    #[bombay(mutating, permission = "send")]
                    pub fn touch(&self) -> u64 { 0 }
                    pub fn peek(&self) -> u64 { 0 }
                }
            },
            Some(&remote),
        );
        let mutability = expanded
            .split("fn operation_mutability")
            .nth(1)
            .expect("mutability table emitted");
        assert!(mutability.contains("\"audit\" => :: core :: option :: Option :: Some (:: bombay :: remote :: OperationMutability :: Mutating)"));
        assert!(mutability.contains("\"balance\" => :: core :: option :: Option :: Some (:: bombay :: remote :: OperationMutability :: ReadOnly)"));
        assert!(mutability.contains("\"touch\" => :: core :: option :: Option :: Some (:: bombay :: remote :: OperationMutability :: Mutating)"));
        assert!(mutability.contains("\"peek\" => :: core :: option :: Option :: Some (:: bombay :: remote :: OperationMutability :: ReadOnly)"));
    }

    #[test]
    fn a_return_type_naming_actor_answer_at_any_depth_mutates_and_is_never_read_only() {
        let remote = json_remote();
        let expanded = expansion(
            parse_quote! {
                impl Ledger {
                    pub fn optional(&self, reply: ReplyHandle<u64>) -> Option<ActorAnswer<Self>> { None }
                    pub fn several(&self, reply: ReplyHandle<u64>) -> Vec<bombay::ActorAnswer<Self>> { Vec::new() }
                    pub fn requests(&self, reply: ReplyHandle<u64>) -> InterpreterRequests<ActorAnswer<Self>> { todo!() }
                    pub fn paired(&self, reply: ReplyHandle<u64>) -> (u8, [ActorAnswer<Self>; 1]) { todo!() }
                    pub fn plain(&self, reply: ReplyHandle<u64>) -> Option<Answer> { None }
                }
            },
            Some(&remote),
        );
        let mutability = expanded
            .split("fn operation_mutability")
            .nth(1)
            .expect("mutability table emitted");
        for wrapped in ["optional", "several", "requests", "paired"] {
            assert!(
                mutability.contains(&format!(
                    "\"{wrapped}\" => :: core :: option :: Option :: Some (:: bombay :: remote :: OperationMutability :: Mutating)"
                )),
                "`{wrapped}` must mutate"
            );
        }
        assert!(mutability.contains("\"plain\" => :: core :: option :: Option :: Some (:: bombay :: remote :: OperationMutability :: ReadOnly)"));

        for output in [
            quote!(Option<ActorAnswer<Self>>),
            quote!(Vec<ActorAnswer<Self>>),
            quote!(InterpreterRequests<bombay::ActorAnswer<Self>>),
            quote!((u8, [ActorAnswer<Self>; 1])),
        ] {
            assert_eq!(
                rejection(
                    parse_quote! {
                        impl Ledger {
                            #[bombay(read_only)]
                            pub fn bad(&self, reply: ReplyHandle<u64>) -> #output { todo!() }
                        }
                    },
                    Some(&remote),
                ),
                "an actor method returning `ActorAnswer` folds continuations into `&mut self` and cannot be `read_only`",
            );
        }
    }

    #[test]
    fn a_read_only_reply_handle_method_stages_an_answer_of_no_actor() {
        // The dispatch of each call, in declaration order.
        fn dispatched(expanded: &str) -> Vec<&str> {
            let answers = expanded
                .split("fn answer")
                .nth(1)
                .and_then(|rest| rest.split("fn settle_unread").next())
                .expect("the answer dispatch is emitted");
            answers
                .split("__BombayCall ::")
                .skip(1)
                .map(str::trim_start)
                .collect()
        }

        let read_only = ":: bombay :: ActorAnswer :: into_actor (< _ as :: bombay :: IntoMethodAnswer < () >> :: into_method_answer (";
        let implementation: ItemImpl = parse_quote! {
            impl Ledger {
                pub fn peek(&self, reply: ReplyHandle<u64>) -> Hidden { todo!() }
                pub fn put(&mut self, reply: ReplyHandle<u64>) -> Hidden { todo!() }
                pub fn staged(&self, reply: ReplyHandle<u64>) -> ActorAnswer<Self> { todo!() }
            }
        };
        let remote = json_remote();
        for target in [None, Some(&remote)] {
            let expanded = expansion(implementation.clone(), target);
            let [peek, put, staged] = dispatched(&expanded)[..] else {
                panic!("three calls are dispatched");
            };
            assert!(
                peek.starts_with("peek") && peek.contains(read_only),
                "{peek}"
            );
            for mutating in [put, staged] {
                assert!(!mutating.contains("into_actor"), "{mutating}");
                assert!(
                    mutating.contains(":: bombay :: IntoMethodAnswer :: into_method_answer ("),
                    "{mutating}"
                );
            }
        }
    }

    #[test]
    fn contradictory_or_unsound_mutability_attributes_are_rejected() {
        let remote = json_remote();
        for (implementation, message) in [
            (
                parse_quote! { impl L { #[bombay(read_only)] pub fn set(&mut self) {} } },
                "a `&mut self` actor method cannot be `read_only`",
            ),
            (
                parse_quote! { impl L { #[bombay(read_only, permission = "stop")] pub fn halt(&self) {} } },
                "a `stop` or `administer` actor method mutates and cannot be `read_only`",
            ),
            (
                parse_quote! { impl L { #[bombay(read_only)] #[bombay(mutating)] pub fn get(&self) {} } },
                "a remote actor method is either `read_only` or `mutating`, not both",
            ),
            (
                parse_quote! { impl L { #[bombay(read_only, read_only)] pub fn get(&self) {} } },
                "duplicate `read_only` or `mutating` entry in `#[bombay(...)]`",
            ),
            (
                parse_quote! { impl L { #[bombay()] pub fn get(&self) {} } },
                "empty `#[bombay(...)]` attribute; expected `permission = \"send\" | \"stop\" | \"administer\"`, `read_only`, `mutating`, `priority = \"high\" | \"normal\"`, `batch`, `flow_key = path`, `unstash_all`, or `bypass_stash`",
            ),
        ] {
            assert_eq!(rejection(implementation, Some(&remote)), message);
        }
    }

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

    #[test]
    fn renamed_remote_expansion_projects_mutability_read_routing_and_read_only_fan_out_client() {
        let mut implementation: ItemImpl = parse_quote! {
            impl Ledger {
                pub const fn balance(&self) -> u64 {
                    self.balance
                }

                pub fn deposit(&mut self, delta: u64) -> u64 {
                    self.balance += delta;
                    self.balance
                }

                #[bombay(permission = "stop")]
                pub const fn halt(&self) -> u64 {
                    self.balance
                }

                #[bombay(permission = "administer")]
                pub const fn inspect_admin(&self) -> u64 {
                    self.balance
                }
            }
        };
        let remote = RemoteArg {
            key: Ident::new("remote", Span::call_site()),
            protocol: None,
            wire: RemoteWireMode::Json,
        };
        let bombay = crate_path(FoundCrate::Name("actor_runtime".to_owned()));
        let expanded = expand_method_calls(&mut implementation, Some(&remote), None, &bombay)
            .expect("renamed remote expansion succeeds")
            .to_string();

        assert!(
            !expanded.contains(":: bombay ::"),
            "renamed expansion must never hardcode `::bombay::`: {expanded}"
        );
        assert!(
            expanded.contains("impl :: actor_runtime :: remote :: RemoteFanOutActor for Ledger")
        );
        assert!(expanded.contains("fn operation_mutability"));
        assert!(expanded.contains("OperationMutability :: ReadOnly"));
        assert!(expanded.contains("OperationMutability :: Mutating"));
        assert!(expanded.contains("call_read"));
        assert!(expanded.contains("call_with_permission"));
        assert!(expanded.contains("read_fan_out"));
        let fan_out_section = expanded
            .split("pub struct LedgerRemoteFanOutClient")
            .nth(1)
            .expect("LedgerRemoteFanOutClient emitted")
            .split("impl :: actor_runtime :: remote :: RemoteActor")
            .next()
            .expect("RemoteActor follows LedgerRemoteFanOutClient");
        assert!(fan_out_section.contains("async fn balance"));
        assert!(!fan_out_section.contains("async fn deposit"));
        assert!(!fan_out_section.contains("async fn halt"));
        assert!(!fan_out_section.contains("async fn inspect_admin"));
    }

    #[test]
    fn write_only_remote_actor_projects_a_zero_method_fan_out_client() {
        let mut implementation: ItemImpl = parse_quote! {
            impl WriterOnly {
                pub fn append(&mut self, value: u64) -> u64 {
                    value
                }
            }
        };
        let remote = RemoteArg {
            key: Ident::new("remote", Span::call_site()),
            protocol: None,
            wire: RemoteWireMode::Json,
        };
        let bombay = crate_path(FoundCrate::Name("actor_runtime".to_owned()));
        let expanded = expand_method_calls(&mut implementation, Some(&remote), None, &bombay)
            .expect("write-only remote expansion succeeds")
            .to_string();
        let fan_out = expanded
            .split("pub struct WriterOnlyRemoteFanOutClient")
            .nth(1)
            .expect("the fan-out client is emitted")
            .split("remote :: RemoteProtocol for WriterOnly")
            .next()
            .expect("the protocol follows the fan-out client");
        assert!(fan_out.contains("fn with_options"));
        assert!(!fan_out.contains("fn append"));
    }

    #[test]
    fn reserved_remote_ref_and_fan_out_ref_method_names_are_rejected() {
        let remote = RemoteArg {
            key: Ident::new("remote", Span::call_site()),
            protocol: None,
            wire: RemoteWireMode::Json,
        };
        let bombay = crate_path(FoundCrate::Name("bombay_rs".to_owned()));
        for name in [
            "with_timeout",
            "with_schema_version",
            "via",
            "with_expected_epoch",
            "with_duplicate_responder_policy",
            "with_milestones",
            "with_read_consolidation",
            "remote_caller",
        ] {
            let ident = Ident::new(name, Span::call_site());
            let mut implementation: ItemImpl = parse_quote! {
                impl Shadowed {
                    fn #ident(&self) -> u64 { 0 }
                }
            };
            let error = expand_method_calls(&mut implementation, Some(&remote), None, &bombay)
                .expect_err("reserved RemoteRef method must be rejected");
            assert_eq!(
                error.to_string(),
                format!(
                    "`RemoteRef` has its own `{name}`, which would shadow this remote actor method; rename this method"
                )
            );
        }

        let mut fan_out_shadowed: ItemImpl = parse_quote! {
            impl ShadowedFanOut {
                fn with_options(&self) -> u64 { 0 }
            }
        };
        let error = expand_method_calls(&mut fan_out_shadowed, Some(&remote), None, &bombay)
            .expect_err("reserved RemoteFanOutRef method must be rejected");
        assert_eq!(
            error.to_string(),
            "`RemoteFanOutRef` has its own `with_options`, which would shadow this remote actor method; rename this method"
        );
    }

    #[test]
    fn reply_handle_call_context_route_key_and_binary_wire_expand_cleanly() {
        let mut implementation: ItemImpl = parse_quote! {
            impl KeyedIngress {
                pub fn submit(
                    &mut self,
                    ctx: CallContext,
                    #[bombay(route_key)] account: String,
                    payload: Bytes,
                    reply: ReplyHandle<u64>,
                ) {
                    let _ = (ctx, account, payload);
                    reply.respond(7);
                }

                pub fn query(
                    &self,
                    #[bombay(route_key)] account: String,
                ) -> u64 {
                    let _ = account;
                    0
                }
            }
        };
        let remote = RemoteArg {
            key: Ident::new("remote", Span::call_site()),
            protocol: None,
            wire: RemoteWireMode::Binary,
        };
        let bombay = crate_path(FoundCrate::Name("actor_runtime".to_owned()));
        let expanded = expand_method_calls(&mut implementation, Some(&remote), None, &bombay)
            .expect("B2+B3+B4+B12 expansion succeeds")
            .to_string();

        assert!(expanded.contains("WireEncoding :: Binary"));
        assert!(expanded.contains("binary_arguments"));
        assert!(expanded.contains("CallOutput :: encode_binary"));
        assert!(expanded.contains("KeyedRemoteActor for KeyedIngress"));
        assert!(expanded.contains("call . call_context"));
        assert!(expanded.contains("IntoMethodAnswer :: into_method_answer"));
        assert!(expanded.contains("ForwardCalls for KeyedIngress"));
    }

    /// The part of `expanded` between `from` and the next `to`.
    fn between<'a>(expanded: &'a str, from: &str, to: &str) -> &'a str {
        expanded
            .split_once(from)
            .unwrap_or_else(|| panic!("`{from}` is emitted: {expanded}"))
            .1
            .split_once(to)
            .unwrap_or_else(|| panic!("`{to}` follows `{from}`"))
            .0
    }

    #[test]
    fn a_high_priority_method_selects_its_lane_and_no_other_actor_declares_lanes() {
        let expanded = expansion(
            parse_quote! {
                impl Breaker {
                    #[bombay(priority = "high")]
                    fn trip(&mut self) {}
                    #[bombay(priority = "normal")]
                    fn reset(&mut self) {}
                    fn record(&mut self, sample: u64) {}
                }
            },
            None,
        );
        assert!(expanded.contains(
            "const LANES : :: bombay :: CallLanes = :: bombay :: CallLanes :: Prioritized ;"
        ));
        assert!(expanded.contains(
            "const MAILBOX_LANES : :: bombay :: CallLanes = < Self as :: bombay :: MethodCalls > :: LANES ;"
        ));
        assert!(expanded.contains("< Self as :: bombay :: MethodCalls > :: priority (message)"));
        let lanes = between(&expanded, "fn priority", "fn answer");
        for (method, lane) in [("trip", "High"), ("reset", "Normal"), ("record", "Normal")] {
            assert!(
                lanes.contains(&format!(
                    "__BombayCall :: {method} (..) => :: bombay :: UserPriority :: {lane} ,"
                )),
                "{lanes}"
            );
        }

        let single = expansion(
            parse_quote! { impl Plain { #[bombay(priority = "normal")] fn record(&mut self) {} } },
            None,
        );
        assert!(!single.contains("CallLanes"));
        assert!(!single.contains("fn priority"));
        assert!(!single.contains("fn message_priority"));
    }

    #[test]
    fn misplaced_and_unknown_priority_entries_are_rejected() {
        for (implementation, message) in [
            (
                parse_quote! { impl L { #[bombay(priority = "urgent")] fn trip(&mut self) {} } },
                "unknown call priority; expected `\"high\"` or `\"normal\"`",
            ),
            (
                parse_quote! { impl L { #[bombay(priority = "high", priority = "high")] fn trip(&mut self) {} } },
                "duplicate `priority` entry in `#[bombay(...)]`",
            ),
            (
                parse_quote! { impl L { #[bombay(priority = "high", permission = "stop")] fn trip(&mut self) {} } },
                "`#[bombay(permission = ...)]` requires `#[bombay::actor(remote)]`",
            ),
        ] {
            assert_eq!(rejection(implementation, None), message);
        }
    }

    #[test]
    fn a_stash_releases_on_unstash_all_and_holds_every_other_call_until_ready() {
        let expanded = expansion(
            parse_quote! {
                #[bombay(stash_unless = Self::is_open, stash_limit = 256)]
                impl Session {
                    fn is_open(&self) -> bool { true }
                    #[bombay(unstash_all)]
                    fn open(&mut self) {}
                    fn send(&mut self, frame: u64) {}
                }
            },
            None,
        );
        assert!(!expanded.contains("stash_unless"));
        assert!(
            expanded.contains(
                ":: bombay :: prelude :: StopOnShutdown < :: bombay :: StashingActor < Session >> ;"
            ),
            "{expanded}"
        );
        let built = between(&expanded, "fn into_behavior", "fn settle_unread");
        assert!(built.contains(
            "StashingActor :: new (self , :: core :: option :: Option :: Some (256) , __bombay_route"
        ));
        assert!(
            built.contains("__BombayCall :: open (..) => :: bombay :: StashRoute :: Release ,")
        );
        for held in ["is_open", "send"] {
            assert!(
                built.contains(&format!(
                    "__BombayCall :: {held} (..) => if Self :: is_open (__bombay_actor . state ()) {{ :: bombay :: StashRoute :: Deliver }} else {{ :: bombay :: StashRoute :: Stash }} ,"
                )),
                "{built}"
            );
        }

        for method in ["open", "is_open", "send"] {
            assert!(
                expanded.contains(&format!(
                    "__BombayCall :: {method} (.. , __bombay_reply_token) => __bombay_reply_token . settle_stash_full () ,"
                )),
                "{expanded}"
            );
        }

        let plain = expansion(
            parse_quote! { impl Session { fn send(&mut self, frame: u64) {} } },
            None,
        );
        assert!(!plain.contains("settle_stash_full"));

        let unbounded = expansion(
            parse_quote! {
                #[bombay(stash_unless = Self::is_open)]
                impl Session { #[bombay(unstash_all)] fn open(&mut self) {} }
            },
            None,
        );
        assert!(unbounded.contains(
            "StashingActor :: new (self , :: core :: option :: Option :: None , __bombay_route"
        ));
    }

    #[test]
    fn a_stash_without_a_release_or_a_release_without_a_stash_is_rejected() {
        for (implementation, message) in [
            (
                parse_quote! { #[bombay(stash_unless = Self::is_open)] impl S { fn send(&mut self) {} } },
                "nothing releases this stash; mark the method that makes the actor ready with `#[bombay(unstash_all)]`",
            ),
            (
                parse_quote! { impl S { #[bombay(unstash_all)] fn open(&mut self) {} } },
                "`#[bombay(unstash_all)]` releases a stash; add `#[bombay(stash_unless = ...)]` to the impl",
            ),
            (
                parse_quote! { #[bombay(stash_limit = 4)] impl S { fn send(&mut self) {} } },
                "`stash_limit` bounds a stash; add `stash_unless = <path to fn(&Self) -> bool>`",
            ),
            (
                parse_quote! { #[bombay(priority = "high")] impl S { fn send(&mut self) {} } },
                "unknown `#[bombay(...)]` attribute on an actor impl; expected `stash_unless = <path to fn(&Self) -> bool>` or `stash_limit = <count>`",
            ),
        ] {
            assert_eq!(rejection(implementation, None), message);
        }
    }

    #[test]
    fn a_batch_method_takes_one_request_per_caller_and_a_batch_per_turn() {
        let expanded = expansion(
            parse_quote! {
                impl Writer {
                    #[bombay(batch = Self::shard)]
                    fn write(&mut self, batch: Batch<u8, BatchedCall<Row, u64>>) {}
                    fn flush(&mut self) {}
                }
            },
            None,
        );
        let calls = between(&expanded, "pub enum __BombayCall", "MethodCalls for Writer");
        assert!(expanded.contains(
            "const DISPATCH : :: bombay :: CallDispatch = :: bombay :: CallDispatch :: Batched ;"
        ), "{expanded}");
        assert!(calls.contains(
            "write (BatchedCall < Row , u64 >) , __BombayBatch (Batch < u8 , BatchedCall < Row , u64 > >) ,"
        ), "{calls}");
        assert!(expanded.contains(
            "__BombayCall :: write (< BatchedCall < Row , u64 > > :: new (request , :: bombay :: ReplyHandle :: from (__bombay_reply_token)))"
        ));
        assert!(expanded.contains("async fn write (& self , request : Row) -> :: core :: result :: Result < u64 , :: bombay :: LocalCallError >"));
        assert!(expanded.contains("< Writer > :: write (self , __bombay_batch)"));
        let batches = between(&expanded, "BatchCalls for Writer", "TryFrom");
        assert!(batches.contains("type Item = BatchedCall < Row , u64 > ;"));
        assert!(batches.contains("type Partition = u8 ;"));
        assert!(batches.contains("Self :: shard (item . request ())"));

        let single_partition = expansion(
            parse_quote! {
                impl Writer {
                    #[bombay(batch)]
                    fn write(&mut self, batch: Batch<(), BatchedCall<Row, ()>>) {}
                }
            },
            None,
        );
        assert!(single_partition.contains("type Partition = () ;"));
    }

    #[test]
    fn batch_methods_of_another_shape_are_rejected() {
        let signature = "`#[bombay(batch)]` applies to a `&self`, `&mut self` or `async` `&self` method whose one parameter is `Batch<Partition, BatchedCall<Request, Output>>`";
        for implementation in [
            parse_quote! { impl W { #[bombay(batch)] fn write(&mut self, batch: Vec<u8>) {} } },
            parse_quote! { impl W { #[bombay(batch)] async fn write(&self, batch: Vec<u8>) {} } },
            parse_quote! { impl W { #[bombay(batch)] fn write(&self, #[bombay(flow_key)] batch: Batch<(), BatchedCall<u8, u8>>) {} } },
            parse_quote! { impl W { #[bombay(batch)] fn write(&mut self) {} } },
            parse_quote! { impl W { #[bombay(batch)] fn write(&mut self, batch: Batch<(), BatchedCall<u8, u8>>, more: u8) {} } },
        ] {
            assert_eq!(rejection(implementation, None), signature);
        }
        assert_eq!(
            rejection(
                parse_quote! { impl W { #[bombay(batch)] fn write(&mut self, batch: Batch<u8, BatchedCall<u8, u8>>) {} } },
                None
            ),
            "name how a request selects its partition: `batch = Self::partition` with `fn partition(request: &Request) -> Partition`"
        );
        assert_eq!(
            rejection(
                parse_quote! {
                    impl W {
                        #[bombay(batch)]
                        fn write(&mut self, batch: Batch<(), BatchedCall<u8, u8>>) {}
                        #[bombay(batch)]
                        fn erase(&mut self, batch: Batch<(), BatchedCall<u8, u8>>) {}
                    }
                },
                None
            ),
            "an actor has at most one `#[bombay(batch)]` method"
        );
    }

    /// The arm of the call enum that runs a formed batch.
    fn batch_arm(expanded: &str) -> &str {
        between(
            expanded,
            "__BombayCall :: __BombayBatch (__bombay_batch) =>",
            "fn settle_unread",
        )
    }

    #[test]
    fn an_async_batch_runs_as_an_effect_on_a_clone_of_the_actor() {
        let expanded = expansion(
            parse_quote! {
                impl<S: Store> Writer<S> {
                    #[bombay(batch)]
                    async fn write(&self, batch: Batch<(), BatchedCall<Row, u64>>) {}
                }
            },
            None,
        );
        let arm = batch_arm(&expanded);
        assert!(
            arm.contains("let __bombay_this = < Writer < S > as :: core :: clone :: Clone > :: clone (self) ;"),
            "{arm}"
        );
        assert!(
            arm.contains(":: bombay :: ActorAnswer :: effect (async move { < Writer < S > > :: write (& __bombay_this , __bombay_batch) . await ; })"),
            "{arm}"
        );
        assert!(
            expanded
                .contains("Writer < S > : :: core :: clone :: Clone + :: core :: marker :: Sync")
        );

        let shared = expansion(
            parse_quote! {
                impl Writer {
                    #[bombay(batch)]
                    fn write(&self, batch: Batch<(), BatchedCall<Row, u64>>) {}
                }
            },
            None,
        );
        let arm = batch_arm(&shared);
        assert!(
            arm.contains("IntoMethodAnswer < () >> :: into_method_answer (< Writer > :: write (self , __bombay_batch))"),
            "{arm}"
        );
    }

    #[test]
    fn an_async_batch_needs_a_shared_receiver_and_returns_nothing() {
        for (implementation, message) in [
            (
                parse_quote! { impl W { #[bombay(batch)] async fn write(&mut self, batch: Batch<(), BatchedCall<u8, u8>>) {} } },
                "async actor methods require &self (with Self: Clone + Sync) so the synchronous actor fold never borrows &mut self across .await; take a trailing ReplyHandle<T> and return reply.respond_async(...) to mutate &mut self first",
            ),
            (
                parse_quote! { impl W { #[bombay(batch)] async fn write(&self, batch: Batch<(), BatchedCall<u8, u8>>) -> u8 { 0 } } },
                "an async `#[bombay(batch)]` method returns `()`; answer each caller with `BatchedCall::reply`",
            ),
        ] {
            assert_eq!(rejection(implementation, None), message);
        }
    }

    #[test]
    fn a_bypassing_method_is_delivered_whatever_the_stash_holds() {
        let expanded = expansion(
            parse_quote! {
                #[bombay(stash_unless = Self::is_open)]
                impl Session {
                    #[bombay(unstash_all)]
                    fn open(&mut self) {}
                    #[bombay(bypass_stash)]
                    fn inspect(&self) -> u64 { 0 }
                }
            },
            None,
        );
        assert!(
            expanded.contains(
                "__BombayCall :: inspect (..) => :: bombay :: StashRoute :: Deliver , } } ;"
            ),
            "{expanded}"
        );
    }

    #[test]
    fn stash_entries_that_cannot_hold_are_rejected() {
        let release = "`#[bombay(unstash_all)]` replays the held calls as its turn ends, so the method must make the actor ready within that turn: write a synchronous `&mut self` method that returns its value, without `ReplyHandle`, `ActorAnswer` or `batch`";
        for (method, message) in [
            (
                quote!(
                    #[bombay(unstash_all)]
                    async fn open(&self) {}
                ),
                release,
            ),
            (
                quote!(
                    #[bombay(unstash_all)]
                    fn open(&self) {}
                ),
                release,
            ),
            (
                quote!(
                    #[bombay(unstash_all)]
                    fn open(&mut self, reply: ReplyHandle<()>) {}
                ),
                release,
            ),
            (
                quote!(
                    #[bombay(unstash_all)]
                    fn open(&mut self) -> ActorAnswer<Self> {
                        todo!()
                    }
                ),
                release,
            ),
            (
                quote!(
                    #[bombay(unstash_all, bypass_stash)]
                    fn open(&mut self) {}
                ),
                "a method either releases the stash with `unstash_all` or passes it with `bypass_stash`, not both",
            ),
            (
                quote!(
                    #[bombay(bypass_stash)]
                    #[bombay(bypass_stash)]
                    fn open(&mut self) {}
                ),
                "duplicate `unstash_all` or `bypass_stash` entry in `#[bombay(...)]`",
            ),
        ] {
            let implementation: ItemImpl = parse_quote! {
                #[bombay(stash_unless = Self::is_open)]
                impl Session {
                    #method
                    #[bombay(unstash_all)]
                    fn reopen(&mut self) {}
                }
            };
            assert_eq!(rejection(implementation, None), message);
        }
        assert_eq!(
            rejection(
                parse_quote! { impl Session { #[bombay(bypass_stash)] fn inspect(&self) {} } },
                None
            ),
            "`#[bombay(bypass_stash)]` runs a call past a stash; add `#[bombay(stash_unless = ...)]` to the impl"
        );
    }

    /// The generated `FlowCalls` impl.
    fn flows(expanded: &str) -> &str {
        between(expanded, "FlowCalls for", "RegisteredActor for")
    }

    #[test]
    fn a_flow_is_the_key_itself_when_every_method_names_one() {
        let expanded = expansion(
            parse_quote! {
                impl<K: Store> Shop<K> {
                    fn owner(order: &Order) -> K { todo!() }
                    fn house() -> K { todo!() }
                    fn sell(&mut self, amount: u64, #[bombay(flow_key)] tenant: K) {}
                    #[bombay(flow_key = Self::owner)]
                    fn cancel(&mut self, order: Order) {}
                    #[bombay(flow_key = Self::house)]
                    fn close(&mut self) {}
                }
            },
            None,
        );
        let flows = flows(&expanded);
        assert!(flows.contains("K : :: core :: clone :: Clone + :: core :: cmp :: Eq + :: core :: hash :: Hash + :: core :: marker :: Send + 'static"), "{flows}");
        for part in [
            "type Flow = K ;",
            "__BombayCall :: sell (_ , __bombay_keyed , ..) => < K as :: core :: clone :: Clone > :: clone (__bombay_keyed) ,",
            "__BombayCall :: cancel (__bombay_keyed , ..) => Self :: owner (__bombay_keyed) ,",
            "__BombayCall :: close (..) => Self :: house () ,",
        ] {
            assert!(flows.contains(part), "{part}: {flows}");
        }
    }

    #[test]
    fn a_flow_is_optional_when_some_calls_name_no_key() {
        let expanded = expansion(
            parse_quote! {
                impl Shop {
                    fn sell(&mut self, #[bombay(flow_key)] tenant: u64) {}
                    fn total(&self) -> u64 { 0 }
                }
            },
            None,
        );
        let flows = flows(&expanded);
        for part in [
            "type Flow = :: core :: option :: Option < u64 > ;",
            "__BombayCall :: sell (__bombay_keyed , ..) => :: core :: option :: Option :: Some (< u64 as :: core :: clone :: Clone > :: clone (__bombay_keyed)) ,",
            "__BombayCall :: total (..) => :: core :: option :: Option :: None ,",
        ] {
            assert!(flows.contains(part), "{part}: {flows}");
        }
        let unkeyed = expansion(
            parse_quote! { impl Shop { fn total(&self) -> u64 { 0 } } },
            None,
        );
        assert!(!unkeyed.contains("FlowCalls"));
    }

    #[test]
    fn a_batch_names_its_flow_by_its_partition_or_its_first_request() {
        let by_partition = expansion(
            parse_quote! {
                impl Writer {
                    #[bombay(batch = Self::shard, flow_key = Self::shard)]
                    fn write(&mut self, batch: Batch<u8, BatchedCall<Row, ()>>) {}
                }
            },
            None,
        );
        for part in [
            "type Flow = u8 ;",
            "__BombayCall :: write (__bombay_keyed) => Self :: shard (__bombay_keyed . request ()) ,",
            "__BombayCall :: __BombayBatch (__bombay_keyed) => :: core :: clone :: Clone :: clone (& __bombay_keyed . partition) ,",
        ] {
            assert!(flows(&by_partition).contains(part), "{part}");
        }
        let by_request = expansion(
            parse_quote! {
                impl Writer {
                    fn tenant(row: &Row) -> u64 { row.tenant }
                    #[bombay(batch, flow_key = Self::tenant)]
                    fn write(&mut self, batch: Batch<(), BatchedCall<Row, ()>>) {}
                }
            },
            None,
        );
        for part in [
            "type Flow = :: core :: option :: Option < u64 > ;",
            "__BombayCall :: write (__bombay_keyed) => :: core :: option :: Option :: Some (Self :: tenant (__bombay_keyed . request ())) ,",
            "__BombayCall :: __BombayBatch (__bombay_keyed) => __bombay_keyed . items . first () . map (| item | Self :: tenant (item . request ())) ,",
        ] {
            assert!(flows(&by_request).contains(part), "{part}");
        }
    }

    #[test]
    fn a_remote_actor_keys_calls_by_their_verified_caller_unless_it_names_another_key() {
        let remote = json_remote();
        let by_caller = expansion(
            parse_quote! {
                impl Desk {
                    pub fn serve(&mut self, question: u64, ctx: CallContext) {}
                    pub fn total(&self) -> u64 { 0 }
                }
            },
            Some(&remote),
        );
        for part in [
            "type Flow = :: core :: option :: Option < :: bombay :: ports :: identity :: PrincipalAid > ;",
            "__BombayCall :: serve (_ , __bombay_keyed , ..) => :: core :: option :: Option :: Some (:: core :: clone :: Clone :: clone (__bombay_keyed . caller_id ())) ,",
        ] {
            assert!(flows(&by_caller).contains(part), "{part}");
        }

        let mixed = expansion(
            parse_quote! {
                impl Desk {
                    pub fn serve(&mut self, ctx: CallContext) {}
                    pub fn act(&mut self, #[bombay(flow_key)] on_behalf_of: PrincipalAid) {}
                }
            },
            Some(&remote),
        );
        assert!(flows(&mixed).contains("type Flow = PrincipalAid ;"));

        let by_tenant = expansion(
            parse_quote! {
                impl Desk {
                    pub fn serve(&mut self, #[bombay(route_key)] tenant: String, ctx: CallContext) {}
                    pub fn act(&mut self, #[bombay(route_key, flow_key)] tenant: String) {}
                }
            },
            Some(&remote),
        );
        let flows = flows(&by_tenant);
        assert!(flows.contains("type Flow = :: core :: option :: Option < String > ;"));
        assert!(
            flows.contains("__BombayCall :: serve (..) => :: core :: option :: Option :: None ,")
        );
        assert!(by_tenant.contains("KeyedRemoteActor for Desk"));
    }

    #[test]
    fn flow_keys_that_name_no_single_key_are_rejected() {
        let function = "`flow_key = path` names a function of this `#[bombay::actor]` impl that returns the key: `flow_key = Self::tenant` with `fn tenant(request: &Request) -> Tenant`";
        for (implementation, message) in [
            (
                parse_quote! { impl S { fn a(&self, #[bombay(flow_key)] x: u8, #[bombay(flow_key)] y: u8) {} } },
                "at most one `#[bombay(flow_key)]` parameter may be declared per method",
            ),
            (
                parse_quote! { impl S { fn k(x: &u8) -> u8 { *x } #[bombay(flow_key = Self::k)] fn a(&self, #[bombay(flow_key)] x: u8) {} } },
                "a method names its flow key once: on one parameter or with `flow_key = path`, not both",
            ),
            (
                parse_quote! { impl S { fn a(&self, #[bombay(flow_key)] x: u8) {} fn b(&self, #[bombay(flow_key)] x: u16) {} } },
                "every flow key of one actor has the same type; this one is `u16` and an earlier one is `u8`",
            ),
            (
                parse_quote! { impl S { fn k(x: &u8) -> u8 { *x } #[bombay(flow_key = Self::k)] fn a(&self, x: u8, y: u8) {} } },
                "`flow_key = path` reads the one argument of a call; mark one parameter of this method with `#[bombay(flow_key)]` instead",
            ),
            (
                parse_quote! { impl S { #[bombay(flow_key = Self::k)] fn a(&self, x: u8) {} } },
                function,
            ),
            (
                parse_quote! { impl S { fn k(&self) -> u8 { 0 } #[bombay(flow_key = Self::k)] fn a(&self, x: u8) {} } },
                function,
            ),
            (
                parse_quote! { impl S { #[bombay(flow_key)] fn a(&self, x: u8) {} } },
                "mark the key parameter itself with `#[bombay(flow_key)]`, or name a function of this impl: `flow_key = Self::tenant`",
            ),
            (
                parse_quote! { impl S { fn a(&self, #[bombay(flow_key)] reply: ReplyHandle<u8>) {} } },
                "`#[bombay(...)]` parameter attributes cannot be applied to `ReplyHandle<T>`",
            ),
            (
                parse_quote! { impl S { fn a(&self, #[bombay(route_key)] x: u8) {} } },
                "parameter `context` and `route_key` attributes require `#[bombay::actor(remote)]`",
            ),
        ] {
            assert_eq!(rejection(implementation, None), message);
        }
        assert_eq!(
            rejection(
                parse_quote! { impl S { pub fn a(&self, #[bombay(flow_key)] ctx: CallContext) {} } },
                Some(&json_remote())
            ),
            "a `CallContext` is no flow key; a remote actor keys its calls by their verified caller unless you mark another argument"
        );
    }

    #[test]
    fn generated_clients_are_named_after_the_actor_and_never_hide_a_named_type() {
        let remote = json_remote();
        let expanded = expansion(
            parse_quote! { impl Counter { pub fn value(&self) -> u64 { 0 } } },
            Some(&remote),
        );
        for client in [
            "CounterClient",
            "CounterForwardClient",
            "CounterCastClient",
            "CounterTryTellClient",
        ] {
            assert!(
                expanded.contains(&format!("pub struct {client} {{")),
                "{client}"
            );
            assert!(expanded.contains(&format!(":: core :: fmt :: Debug for {client} {{")));
        }
        assert!(expanded.contains("type Client = CounterClient ;"));
        assert!(!expanded.contains("Deref"));

        let hidden = expansion(
            parse_quote! { impl Counter { fn attach(&mut self, client: CounterClient) {} } },
            None,
        );
        assert!(hidden.contains("pub struct __BombayClient {"));
        assert!(hidden.contains("client : CounterClient"));
    }

    #[test]
    fn a_remote_client_offers_every_call_option_without_an_import() {
        let remote = json_remote();
        let expanded = expansion(
            parse_quote! { impl Counter { pub fn value(&self) -> u64 { 0 } } },
            Some(&remote),
        );
        let client = between(
            &expanded,
            "pub struct CounterRemoteClient",
            "pub struct CounterRemoteFanOutClient",
        );
        assert!(
            client
                .contains("AsRef < :: bombay :: remote :: RemoteCaller > for CounterRemoteClient")
        );
        assert!(client.contains(":: core :: fmt :: Debug for CounterRemoteClient"));
        for option in [
            "with_timeout",
            "with_schema_version",
            "via",
            "with_expected_epoch",
            "with_duplicate_responder_policy",
            "with_milestones",
            "with_read_consolidation",
        ] {
            assert!(
                client.contains(&format!("pub fn {option} (self , value :")),
                "{option}"
            );
            assert!(client.contains(&format!("RemoteCallOptions > :: {option} (self , value)")));
        }
        assert!(client.contains("pub fn remote_caller (& self)"));
    }
}
