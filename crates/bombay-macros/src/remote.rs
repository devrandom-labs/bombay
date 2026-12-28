//! `#[bombay::actor(remote)]` client, `CallContext`, `wire = "binary"`, and `KeyedRemoteActor` codegen (`B3`, `B4`, `B12`).

use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::quote;
use syn::ext::IdentExt;
use syn::{Error, Ident, ItemImpl, LitStr, Result, Type, Visibility};

use crate::RemoteArg;
use crate::client::ClientNames;
use crate::generics::ActorGenerics;
use crate::method::{CallMethod, MethodMutability, ParamRole, documentation};

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum RemoteWireMode {
    Json,
    Binary,
}

impl RemoteWireMode {
    pub(crate) fn encoding_tokens(self, bombay: &TokenStream2) -> TokenStream2 {
        match self {
            Self::Json => quote!(#bombay::remote::WireEncoding::Json),
            Self::Binary => quote!(#bombay::remote::WireEncoding::Binary),
        }
    }
}

const MAX_WIRE_NAME_BYTES: usize = 256;

fn routable(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_WIRE_NAME_BYTES
        && !matches!(name, "." | "..")
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

fn wire_name(call: &CallMethod<'_>) -> String {
    call.method.sig.ident.unraw().to_string()
}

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

fn mesh_identity() -> Ident {
    Ident::new("__BombayMeshIdentity", Span::mixed_site())
}

/// The options of `RemoteCallOptions`, as methods that need no import.
///
/// `validate_remote_methods` refuses an actor method of the same name.
fn remote_options(bombay: &TokenStream2, identity: &Ident) -> TokenStream2 {
    let options = quote!(<Self as #bombay::remote::RemoteCallOptions<#identity>>);
    let builders = [
        (
            "with_timeout",
            quote!(::core::time::Duration),
            "This client with every call waiting at most `value` for its reply. An expired wait leaves the call uncertain, never refused.",
        ),
        (
            "with_schema_version",
            quote!(::core::num::NonZeroU64),
            "Require schema version `value` in the peer's discovery advertisement.",
        ),
        (
            "via",
            quote!(#bombay::remote::NodeAid),
            "Route every call through the authenticated forwarding gateway `value`.",
        ),
        (
            "with_expected_epoch",
            quote!(#bombay::remote::ExpectedEpoch),
            "Require the responder's ownership epoch to satisfy `value`.",
        ),
        (
            "with_duplicate_responder_policy",
            quote!(#bombay::remote::DuplicateResponderPolicy),
            "Handle duplicate responders to a command as `value` states.",
        ),
        (
            "with_milestones",
            quote!(#bombay::remote::MilestoneMode),
            "Stream the milestones `value` states for commands.",
        ),
        (
            "with_read_consolidation",
            quote!(#bombay::remote::ReadConsolidation),
            "Consolidate the verified replies to reads as `value` states.",
        ),
    ]
    .map(|(name, ty, docs)| {
        let name = Ident::new(name, Span::call_site());
        quote! {
            #[doc = #docs]
            #[must_use]
            #[allow(dead_code, reason = "every remote client offers every call option")]
            pub fn #name(self, value: #ty) -> Self {
                #options::#name(self, value)
            }
        }
    });
    quote! {
        #(#builders)*

        #[doc = "Borrow the `RemoteCaller` for milestone commands or full read collection."]
        #[must_use]
        #[allow(dead_code, reason = "every remote client offers every call option")]
        pub fn remote_caller(&self) -> &#bombay::remote::RemoteCaller<#identity> {
            #options::remote_caller(self)
        }
    }
}

/// One generated client over `caller`: the struct, the conversions
/// `RemoteCallOptions` and `FanOutCallOptions` need, and `items`.
fn caller_client(
    client: &Ident,
    caller: &CallerField,
    bombay: &TokenStream2,
    wire_mode: RemoteWireMode,
    items: &TokenStream2,
) -> TokenStream2 {
    let CallerField { ident: field, ty } = caller;
    let identity = mesh_identity();
    let name = client.to_string();
    let wire_encoding = wire_mode.encoding_tokens(bombay);
    let mesh = quote!(#bombay::remote::MeshIdentity);
    quote! {
        #[doc(hidden)]
        #[allow(
            missing_docs,
            non_camel_case_types,
            reason = "generated client named after its actor and reached through `RemoteRef` or `RemoteFanOutRef`"
        )]
        pub struct #client<#identity: #mesh> {
            #field: #ty,
        }

        impl<#identity: #mesh> ::core::clone::Clone for #client<#identity> {
            fn clone(&self) -> Self {
                Self {
                    #field: ::core::clone::Clone::clone(&self.#field),
                }
            }
        }

        impl<#identity: #mesh> ::core::convert::AsRef<#ty> for #client<#identity> {
            fn as_ref(&self) -> &#ty {
                &self.#field
            }
        }

        impl<#identity: #mesh> ::core::fmt::Debug for #client<#identity> {
            fn fmt(&self, formatter: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                formatter
                    .debug_struct(#name)
                    .field("caller", &self.#field)
                    .finish_non_exhaustive()
            }
        }

        impl<#identity: #mesh> ::core::convert::From<#ty> for #client<#identity> {
            fn from(#field: #ty) -> Self {
                Self {
                    #field: #field.with_wire_encoding(#wire_encoding),
                }
            }
        }

        impl<#identity: #mesh> #client<#identity> {
            #items
        }
    }
}

/// The one field of a generated remote client.
struct CallerField {
    ident: Ident,
    ty: TokenStream2,
}

impl CallerField {
    fn new(ty: TokenStream2) -> Self {
        Self {
            ident: Ident::new("__bombay_caller", Span::mixed_site()),
            ty,
        }
    }
}

fn remote_client(
    calls: &[CallMethod<'_>],
    bombay: &TokenStream2,
    client: &Ident,
    wire_mode: RemoteWireMode,
) -> TokenStream2 {
    let identity = mesh_identity();
    let field = CallerField::new(quote!(#bombay::remote::RemoteCaller<#identity>));
    let caller = &field.ident;
    let options = remote_options(bombay, &identity);
    let methods = calls.iter().map(|call| {
        let name = &call.method.sig.ident;
        let method = wire_name(call);
        let visibility = &call.method.vis;
        let conditions = &call.conditions;
        let docs = documentation(&call.method.attrs);
        let arguments: Vec<&Ident> = call.wire_params().map(|p| &p.ident).collect();
        let argument_types: Vec<&Type> = call.wire_params().map(|p| &p.ty).collect();
        let output = &call.output;
        let invoke = match call.mutability {
            MethodMutability::ReadOnly => quote! {
                self.#caller
                    .call_read(#method, (#(#arguments,)*))
                    .await
            },
            MethodMutability::Mutating => {
                let permission = call.permission.tokens(bombay);
                quote! {
                    self.#caller
                        .call_with_permission(#method, #permission, (#(#arguments,)*))
                        .await
                }
            }
        };
        quote! {
            #(#conditions)*
            #(#docs)*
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
                #invoke
            }
        }
    });
    let items = quote! {
        #options

        #(#methods)*
    };
    caller_client(client, &field, bombay, wire_mode, &items)
}

fn remote_fan_out_client(
    calls: &[CallMethod<'_>],
    bombay: &TokenStream2,
    client: &Ident,
    wire_mode: RemoteWireMode,
) -> TokenStream2 {
    let identity = mesh_identity();
    let field = CallerField::new(quote!(#bombay::remote::FanOutCaller<#identity>));
    let caller = &field.ident;
    let methods = calls
        .iter()
        .filter(|call| call.mutability == MethodMutability::ReadOnly)
        .map(|call| {
            let name = &call.method.sig.ident;
            let method = wire_name(call);
            let visibility = &call.method.vis;
            let conditions = &call.conditions;
            let docs = documentation(&call.method.attrs);
            let arguments: Vec<&Ident> = call.wire_params().map(|p| &p.ident).collect();
            let argument_types: Vec<&Type> = call.wire_params().map(|p| &p.ty).collect();
            let output = &call.output;
            quote! {
                #(#conditions)*
                #(#docs)*
                ///
                /// # Errors
                /// Returns `RemoteRefusal` when the fan-out read was refused before sending.
                #[allow(dead_code, reason = "the fan-out client mirrors every read-only actor method")]
                #visibility async fn #name(
                    &self
                    #(, #arguments: #argument_types)*
                ) -> ::core::result::Result<
                    #bombay::remote::FanOutReadOutcome<
                        #output,
                        <#identity as #bombay::remote::MeshIdentity>::Error,
                    >,
                    #bombay::remote::RemoteRefusal,
                > {
                    self.#caller
                        .read_fan_out(#method, (#(#arguments,)*))
                        .await
                }
            }
        });
    let items = quote! {
        #[doc = "Apply fan-out target, consolidation, responder bound, epoch and timeout options."]
        #[must_use]
        #[allow(dead_code, reason = "every fan-out client offers its options")]
        pub fn with_options(self, options: #bombay::remote::FanOutReadOptions) -> Self {
            <Self as #bombay::remote::FanOutCallOptions<#identity>>::with_options(self, options)
        }

        #(#methods)*
    };
    caller_client(client, &field, bombay, wire_mode, &items)
}

fn validate_remote_methods<'a>(calls: &'a [CallMethod<'a>]) -> Result<Option<Type>> {
    if let Some((call, shadowed)) = calls.iter().find_map(|call| {
        let name = wire_name(call);
        matches!(
            name.as_str(),
            "with_timeout"
                | "with_schema_version"
                | "via"
                | "with_expected_epoch"
                | "with_duplicate_responder_policy"
                | "with_milestones"
                | "with_read_consolidation"
                | "remote_caller"
        )
        .then_some((call, name))
    }) {
        return Err(Error::new_spanned(
            &call.method.sig.ident,
            format!(
                "`RemoteRef` has its own `{shadowed}`, which would shadow this remote actor method; rename this method"
            ),
        ));
    }
    if let Some(call) = calls.iter().find(|call| wire_name(call) == "with_options") {
        return Err(Error::new_spanned(
            &call.method.sig.ident,
            "`RemoteFanOutRef` has its own `with_options`, which would shadow this remote actor method; rename this method",
        ));
    }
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

    let first_route_key = calls.iter().find_map(CallMethod::route_key_param);
    if let Some(expected_key) = first_route_key {
        let expected_tokens = {
            let ty = &expected_key.ty;
            quote!(#ty).to_string()
        };
        for call in calls {
            let Some(found) = call.route_key_param() else {
                return Err(Error::new_spanned(
                    &call.method.sig.ident,
                    "every method in a key-routed `#[bombay::actor(remote)]` impl must mark one parameter with `#[bombay(route_key)]`",
                ));
            };
            let found_ty = &found.ty;
            if quote!(#found_ty).to_string() != expected_tokens {
                return Err(Error::new(
                    found.span_attr.unwrap_or_else(Span::call_site),
                    "all `#[bombay(route_key)]` parameters in one actor impl must share the same key type",
                ));
            }
        }
        return Ok(Some(expected_key.ty.clone()));
    }
    Ok(None)
}

struct WireDispatchBindings<'a> {
    wire_bindings: Vec<Ident>,
    wire_types: Vec<&'a Type>,
    client_args: Vec<TokenStream2>,
    route_key_ident: Option<Ident>,
}

fn collect_dispatch_bindings<'a>(
    call: &'a CallMethod<'_>,
    permission: &TokenStream2,
) -> WireDispatchBindings<'a> {
    let mut wire_bindings = Vec::new();
    let mut wire_types = Vec::new();
    let mut client_args = Vec::new();
    let mut route_key_ident = None;

    for (index, param) in call.params.iter().enumerate() {
        match param.role {
            ParamRole::Context => {
                client_args.push(quote!(call.call_context(#permission)));
            }
            ParamRole::WireArgument | ParamRole::RouteKey => {
                let binding = Ident::new(&format!("__bombay_wire_{index}"), Span::mixed_site());
                if param.role == ParamRole::RouteKey {
                    route_key_ident = Some(binding.clone());
                }
                wire_types.push(&param.ty);
                wire_bindings.push(binding.clone());
                client_args.push(quote!(#binding));
            }
        }
    }

    WireDispatchBindings {
        wire_bindings,
        wire_types,
        client_args,
        route_key_ident,
    }
}

fn wire_codec_tokens(
    bombay: &TokenStream2,
    wire_mode: RemoteWireMode,
    wire_bindings: &[Ident],
    wire_types: &[&Type],
) -> (TokenStream2, TokenStream2) {
    match wire_mode {
        RemoteWireMode::Json => (
            quote! {
                let (#(#wire_bindings,)*) = call
                    .arguments::<(#(#wire_types,)*)>()
                    .map_err(#bombay::remote::DispatchError::Arguments)?;
            },
            quote! {
                #bombay::remote::CallOutput::encode(&output)
                    .map_err(#bombay::remote::DispatchError::Output)
            },
        ),
        RemoteWireMode::Binary => (
            quote! {
                let (#(#wire_bindings,)*) = call
                    .binary_arguments::<(#(#wire_types,)*)>()
                    .map_err(#bombay::remote::DispatchError::BinaryArguments)?;
            },
            quote! {
                #bombay::remote::CallOutput::encode_binary(&output)
                    .map_err(#bombay::remote::DispatchError::BinaryOutput)
            },
        ),
    }
}

fn dispatch_method_arm(
    call: &CallMethod<'_>,
    bombay: &TokenStream2,
    wire_mode: RemoteWireMode,
    keyed_pool: bool,
    client: &TokenStream2,
) -> TokenStream2 {
    let name = &call.method.sig.ident;
    let method = wire_name(call);
    let conditions = &call.conditions;
    let permission = call.permission.tokens(bombay);
    let WireDispatchBindings {
        wire_bindings,
        wire_types,
        client_args,
        route_key_ident,
    } = collect_dispatch_bindings(call, &permission);
    let (decode_args, encode_out) =
        wire_codec_tokens(bombay, wire_mode, &wire_bindings, &wire_types);
    let invoke = if keyed_pool {
        let key_ident = route_key_ident.expect("validated route_key exists on every keyed method");
        quote! {
            let __bombay_shard = pool.for_key(::core::clone::Clone::clone(&#key_ident));
            let output = <#client>::#name(&__bombay_shard #(, #client_args)*).await?;
        }
    } else {
        quote! {
            let output = <#client>::#name(actor #(, #client_args)*).await?;
        }
    };

    quote! {
        #(#conditions)*
        #method => {
            #decode_args
            #invoke
            #encode_out
        }
    }
}

/// The route key type and wire encoding of one key-routed remote actor.
struct KeyedRoute {
    key_ty: Type,
    wire_mode: RemoteWireMode,
}

fn keyed_remote_actor(
    calls: &[CallMethod<'_>],
    actor: &Type,
    bombay: &TokenStream2,
    local_client: &TokenStream2,
    generics: &ActorGenerics,
    route: &KeyedRoute,
) -> TokenStream2 {
    let (impl_generics, _, where_clause) = generics.generics.split_for_impl();
    let KeyedRoute { key_ty, wire_mode } = route;
    let wire_mode = *wire_mode;
    let keyed_dispatched = calls
        .iter()
        .map(|call| dispatch_method_arm(call, bombay, wire_mode, true, local_client));
    quote! {
        impl #impl_generics #bombay::remote::KeyedRemoteActor for #actor #where_clause {
            type RouteKey = #key_ty;

            async fn dispatch_keyed<__BombayTarget>(
                pool: &__BombayTarget,
                call: #bombay::remote::InboundCall,
            ) -> ::core::result::Result<
                #bombay::remote::CallOutput,
                #bombay::remote::DispatchError,
            >
            where
                __BombayTarget: #bombay::remote::KeyedActorTarget<Self, Self::RouteKey>,
            {
                match call.method() {
                    #(#keyed_dispatched)*
                    other => ::core::result::Result::Err(
                        #bombay::remote::DispatchError::UnknownMethod(::core::convert::From::from(other)),
                    ),
                }
            }
        }
    }
}

pub(crate) fn remote_actor(
    calls: &[CallMethod<'_>],
    implementation: &ItemImpl,
    remote: &RemoteArg,
    bombay: &TokenStream2,
    names: &ClientNames,
    generics: &ActorGenerics,
) -> Result<TokenStream2> {
    let actor: &Type = &implementation.self_ty;
    let route_key_ty = validate_remote_methods(calls)?;
    generics.require_concrete_wire(calls)?;
    let (impl_generics, ty_generics, where_clause) = generics.generics.split_for_impl();
    let (protocol_generics, _, _) = generics.unbounded.split_for_impl();
    let local = names.local();
    let local_client = quote!(#local #ty_generics);
    let protocol = protocol_name(actor, remote)?;
    let identity = mesh_identity();
    let wire_mode = remote.wire;
    let dispatched = calls
        .iter()
        .map(|call| dispatch_method_arm(call, bombay, wire_mode, false, &local_client));
    let permissions = calls.iter().map(|call| {
        let method = wire_name(call);
        let conditions = &call.conditions;
        let permission = call.permission.tokens(bombay);
        quote! {
            #(#conditions)*
            #method => ::core::option::Option::Some(#permission),
        }
    });
    let mutabilities = calls.iter().map(|call| {
        let method = wire_name(call);
        let conditions = &call.conditions;
        let mutability = call.mutability.tokens(bombay);
        quote! {
            #(#conditions)*
            #method => ::core::option::Option::Some(#mutability),
        }
    });
    let ClientNames {
        remote: remote_name,
        remote_fan_out: fan_out_name,
        ..
    } = names;
    let client = remote_client(calls, bombay, remote_name, wire_mode);
    let fan_out_client = remote_fan_out_client(calls, bombay, fan_out_name, wire_mode);

    let keyed_impl = route_key_ty.map(|key_ty| {
        keyed_remote_actor(
            calls,
            actor,
            bombay,
            &local_client,
            generics,
            &KeyedRoute { key_ty, wire_mode },
        )
    });

    Ok(quote! {
        #client
        #fan_out_client

        impl #protocol_generics #bombay::remote::RemoteProtocol for #actor {
            const PROTOCOL: &'static str = #protocol;
            type RemoteClient<#identity: #bombay::remote::MeshIdentity> = #remote_name<#identity>;

            fn operation_permission(
                method: &str,
            ) -> ::core::option::Option<#bombay::ports::identity::OperationPermission> {
                match method {
                    #(#permissions)*
                    _ => ::core::option::Option::None,
                }
            }

            fn operation_mutability(
                method: &str,
            ) -> ::core::option::Option<#bombay::remote::OperationMutability> {
                match method {
                    #(#mutabilities)*
                    _ => ::core::option::Option::None,
                }
            }

        }

        impl #protocol_generics #bombay::remote::RemoteFanOutProtocol for #actor {
            type RemoteFanOutClient<#identity: #bombay::remote::MeshIdentity> =
                #fan_out_name<#identity>;
        }

        impl #impl_generics #bombay::remote::RemoteActor for #actor #where_clause {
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

        impl #impl_generics #bombay::remote::RemoteFanOutActor for #actor #where_clause {}

        #keyed_impl
    })
}
