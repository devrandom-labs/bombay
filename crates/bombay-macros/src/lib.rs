//! The `#[bombay::actor]` projection from an ordinary `impl` to a Bombay actor,
//! and the `#[bombay::main]` and `#[bombay::test]` entrypoints.

mod client;
mod entrypoint;
mod generics;
mod method;
mod remote;

use proc_macro::TokenStream;
use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::{
    Error, FnArg, Ident, ImplItem, ItemFn, ItemImpl, LitStr, Result, Token, Type, Visibility,
    braced, parse_macro_input, parse_quote,
};

use client::client;
use entrypoint::{Entrypoint, EntrypointRuntime, expand_entrypoint};
use generics::ActorGenerics;
use method::{call_method, call_type, extract_method_meta, reject_bombay_attrs};
use remote::{RemoteWireMode, remote_actor};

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

fn expand_method_calls(
    implementation: &mut ItemImpl,
    remote: Option<&RemoteArg>,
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
    generics.bind(actor, &calls);
    let (impl_generics, ty_generics, where_clause) = generics.generics.split_for_impl();
    let reply = Ident::new("__bombay_reply_token", Span::mixed_site());
    let call_type = call_type(&calls, actor, bombay, &reply, &generics);
    let client = client(&calls, actor, bombay, &reply, &generics);
    let remote = remote
        .map(|remote| remote_actor(&calls, actor, remote, bombay, &generics))
        .transpose()?;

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

            impl #impl_generics #bombay::RegisteredActor for #actor #where_clause {
                type Behavior = #bombay::prelude::StopOnShutdown<#bombay::MethodActor<#actor>>;
                type Client = __BombayClient #ty_generics;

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

#[cfg(test)]
mod tests {
    use quote::{ToTokens, quote};

    use super::method::without_self;
    use super::{
        ActorGenerics, FoundCrate, Ident, ItemImpl, RemoteArg, RemoteWireMode, Span, Type,
        crate_path, expand_method_calls, parse_quote,
    };

    fn json_remote() -> RemoteArg {
        RemoteArg {
            key: Ident::new("remote", Span::call_site()),
            protocol: None,
            wire: RemoteWireMode::Json,
        }
    }

    fn rejection(mut implementation: ItemImpl, remote: Option<&RemoteArg>) -> String {
        let bombay = crate_path(FoundCrate::Name("bombay_rs".to_owned()));
        expand_method_calls(&mut implementation, remote, &bombay)
            .expect_err("the method actor must be rejected")
            .to_string()
    }

    fn expansion(mut implementation: ItemImpl, remote: Option<&RemoteArg>) -> String {
        let bombay = crate_path(FoundCrate::Name("bombay_rs".to_owned()));
        expand_method_calls(&mut implementation, remote, &bombay)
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
            .split("impl < S : Store > __BombayTryTellClient < S >")
            .nth(1)
            .expect("__BombayTryTellClient methods emitted");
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
        assert!(expanded.contains("< __BombayClient < S > > :: get"));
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
                "empty `#[bombay(...)]` attribute; expected `permission = \"send\" | \"stop\" | \"administer\"`, `read_only`, or `mutating`",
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
        let expanded = expand_method_calls(&mut implementation, Some(&remote), &bombay)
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
            .split("pub struct __BombayRemoteFanOutClient")
            .nth(1)
            .expect("__BombayRemoteFanOutClient emitted")
            .split("impl :: actor_runtime :: remote :: RemoteActor")
            .next()
            .expect("RemoteActor follows __BombayRemoteFanOutClient");
        assert!(fan_out_section.contains("async fn balance"));
        assert!(!fan_out_section.contains("async fn deposit"));
        assert!(!fan_out_section.contains("async fn halt"));
        assert!(!fan_out_section.contains("async fn inspect_admin"));
    }

    #[test]
    fn write_only_remote_actor_projects_dead_code_allowed_fan_out_client() {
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
        let expanded = expand_method_calls(&mut implementation, Some(&remote), &bombay)
            .expect("write-only remote expansion succeeds")
            .to_string();
        assert!(expanded.contains("write-only remote actors project a zero-method fan-out client"));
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
            let error = expand_method_calls(&mut implementation, Some(&remote), &bombay)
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
        let error = expand_method_calls(&mut fan_out_shadowed, Some(&remote), &bombay)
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
        let expanded = expand_method_calls(&mut implementation, Some(&remote), &bombay)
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
}
