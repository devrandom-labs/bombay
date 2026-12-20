//! The `#[bombay::actor]` projection from an ordinary `impl` to a Bombay actor.

mod method;
mod remote;

use proc_macro::TokenStream;
use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::{
    Error, FnArg, Ident, ImplItem, ItemImpl, LitStr, Result, Token, Type, Visibility, braced,
    parse_macro_input, parse_quote,
};

use method::{call_method, call_type, client, extract_method_meta, reject_bombay_attrs};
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
                if input.peek(Token![,]) {
                    input.parse::<Token![,]>()?;
                } else if !input.is_empty() {
                    return Err(input.error("expected `,` between actor arguments"));
                }
                continue;
            }
            input.parse::<Token![=]>()?;

            match key_name.as_str() {
                "wire" => {
                    let literal: LitStr = input.parse()?;
                    let mode = match literal.value().as_str() {
                        "json" => RemoteWireMode::Json,
                        "binary" => RemoteWireMode::Binary,
                        _ => {
                            return Err(Error::new_spanned(
                                literal,
                                "unknown wire encoding; expected `\"json\"` or `\"binary\"`",
                            ));
                        }
                    };
                    wire_arg = Some((key, mode));
                }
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
    if !implementation.generics.params.is_empty() {
        return Err(Error::new_spanned(
            &implementation.generics,
            "a method-call actor cannot be generic; write `receive` for a generic actor",
        ));
    }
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
            .split("pub struct RemoteFanOutClient")
            .nth(1)
            .expect("RemoteFanOutClient emitted")
            .split("impl :: actor_runtime :: remote :: RemoteActor")
            .next()
            .expect("RemoteActor follows RemoteFanOutClient");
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
