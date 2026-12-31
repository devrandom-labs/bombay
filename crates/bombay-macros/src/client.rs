//! Local method-actor clients: `Client`, `ForwardClient`, `CastClient`, and `TryTellClient`.

use proc_macro2::{Span, TokenStream as TokenStream2, TokenTree};
use quote::{ToTokens, quote};
use syn::ext::IdentExt;
use syn::{Ident, ItemImpl, Type};

use crate::generics::ActorGenerics;
use crate::method::{AnswerShape, CallMethod, documentation};

/// The names of the clients generated for one actor.
///
/// `Counter` gets `CounterClient`, `CounterForwardClient` and so on, so a
/// compiler message names the actor. The clients live in an anonymous
/// `const`, whose items hide the module's items of the same name: a name the
/// `impl` itself uses for something else keeps a `__Bombay` prefix instead.
pub(crate) struct ClientNames {
    local: Ident,
    forward: Ident,
    cast: Ident,
    try_tell: Ident,
    pub(crate) remote: Ident,
    pub(crate) remote_fan_out: Ident,
}

impl ClientNames {
    pub(crate) fn new(implementation: &ItemImpl) -> Self {
        let actor = actor_name(&implementation.self_ty);
        let name = |suffix: &str| {
            let named = actor
                .as_ref()
                .map(|actor| Ident::new(&format!("{actor}{suffix}"), Span::call_site()))
                .filter(|named| !mentions(implementation.to_token_stream(), named));
            named.unwrap_or_else(|| Ident::new(&format!("__Bombay{suffix}"), Span::call_site()))
        };
        Self {
            local: name("Client"),
            forward: name("ForwardClient"),
            cast: name("CastClient"),
            try_tell: name("TryTellClient"),
            remote: name("RemoteClient"),
            remote_fan_out: name("RemoteFanOutClient"),
        }
    }

    /// The local client, which `ActorRef` names.
    pub(crate) const fn local(&self) -> &Ident {
        &self.local
    }
}

fn actor_name(actor: &Type) -> Option<String> {
    match actor {
        Type::Path(path) => path
            .path
            .segments
            .last()
            .map(|segment| segment.ident.unraw().to_string()),
        Type::Group(group) => actor_name(&group.elem),
        Type::Paren(paren) => actor_name(&paren.elem),
        _ => None,
    }
}

fn mentions(tokens: TokenStream2, name: &Ident) -> bool {
    tokens.into_iter().any(|token| match token {
        TokenTree::Ident(ident) => ident == *name,
        TokenTree::Group(group) => mentions(group.stream(), name),
        TokenTree::Punct(_) | TokenTree::Literal(_) => false,
    })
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
    let arguments: Vec<&Ident> = call.params.iter().map(|p| &p.ident).collect();
    let argument_types: Vec<&Type> = call.params.iter().map(|p| &p.ty).collect();
    let output = &call.output;
    let value = call.call_value(&arguments, &quote!(#reply), bombay);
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
            self.local.call_method(move |#reply| #value).await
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
    let arguments: Vec<&Ident> = call.params.iter().map(|p| &p.ident).collect();
    let argument_types: Vec<&Type> = call.params.iter().map(|p| &p.ty).collect();
    let output = &call.output;
    let value = call.call_value(&arguments, &quote!(#reply), bombay);
    quote! {
        #(#conditions)*
        #[allow(dead_code, reason = "the forward client mirrors every actor method")]
        #visibility fn #name(
            &self
            #(, #arguments: #argument_types)*,
            #forwarded_reply: #bombay::ReplyHandle<#output>,
        ) -> #bombay::Answer {
            self.local
                .deliver_with_reply(#forwarded_reply, move |#reply| #value)
        }
    }
}

fn cast_method_tokens(call: &CallMethod<'_>, bombay: &TokenStream2) -> TokenStream2 {
    let name = &call.method.sig.ident;
    let visibility = &call.method.vis;
    let conditions = &call.conditions;
    let arguments: Vec<&Ident> = call.params.iter().map(|p| &p.ident).collect();
    let argument_types: Vec<&Type> = call.params.iter().map(|p| &p.ty).collect();
    let value = call.call_value(&arguments, &quote!(#bombay::CallReply::detached()), bombay);
    quote! {
        #(#conditions)*
        #[allow(dead_code, reason = "the cast client mirrors every unit-output actor method")]
        #visibility fn #name(
            &self
            #(, #arguments: #argument_types)*
        ) -> #bombay::Answer {
            self.local.deliver(#value)
        }
    }
}

fn try_tell_method_tokens(call: &CallMethod<'_>, bombay: &TokenStream2) -> TokenStream2 {
    let name = &call.method.sig.ident;
    let visibility = &call.method.vis;
    let conditions = &call.conditions;
    let docs = documentation(&call.method.attrs);
    let arguments: Vec<&Ident> = call.params.iter().map(|p| &p.ident).collect();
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
                .try_send(__BombayCall::#name(#(#arguments,)* #bombay::CallReply::detached()))
                .map_err(|refused| refused.map_message(|_| ()))
        }
    }
}

/// One generated client over the actor's `LocalClient`: the struct, its
/// construction, a `Debug` that shows the actor's address, and `methods`.
fn local_client(
    client: &Ident,
    actor: &Type,
    bombay: &TokenStream2,
    generics: &ActorGenerics,
    methods: impl Iterator<Item = TokenStream2>,
) -> TokenStream2 {
    let (impl_generics, ty_generics, where_clause) = generics.generics.split_for_impl();
    let name = client.to_string();
    quote! {
        #[doc(hidden)]
        #[allow(
            missing_docs,
            non_camel_case_types,
            reason = "generated client named after its actor and reached through `ActorRef` and `bombay::calls`"
        )]
        pub struct #client #impl_generics #where_clause {
            local: #bombay::LocalClient<#actor>,
        }

        impl #impl_generics ::core::convert::From<#bombay::LocalClient<#actor>> for #client #ty_generics #where_clause {
            fn from(local: #bombay::LocalClient<#actor>) -> Self {
                Self { local }
            }
        }

        impl #impl_generics ::core::fmt::Debug for #client #ty_generics #where_clause {
            fn fmt(&self, formatter: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                formatter
                    .debug_struct(#name)
                    .field(
                        "address",
                        &self.local.recipient().map(|recipient| recipient.address()),
                    )
                    .finish_non_exhaustive()
            }
        }

        impl #impl_generics #client #ty_generics #where_clause {
            #(#methods)*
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
    names: &ClientNames,
    generics: &ActorGenerics,
) -> TokenStream2 {
    let (impl_generics, ty_generics, where_clause) = generics.generics.split_for_impl();
    let ClientNames {
        local,
        forward,
        cast,
        try_tell,
        ..
    } = names;
    let reply = Ident::new("__bombay_reply_token", Span::mixed_site());
    let forwarded_reply = Ident::new("__bombay_forwarded_reply", Span::mixed_site());
    let methods = calls
        .iter()
        .map(|call| client_method_tokens(call, bombay, &reply));
    let forward_methods = calls
        .iter()
        .map(|call| forward_method_tokens(call, bombay, &reply, &forwarded_reply));
    let cast_methods = calls
        .iter()
        .filter(|call| call.is_unit_output())
        .map(|call| cast_method_tokens(call, bombay));
    let try_tell_methods = calls
        .iter()
        .filter(|call| call.is_unit_output() && call.shape == AnswerShape::Immediate)
        .map(|call| try_tell_method_tokens(call, bombay));
    let client = local_client(local, actor, bombay, generics, methods);
    let forward_client = local_client(forward, actor, bombay, generics, forward_methods);
    let cast_client = local_client(cast, actor, bombay, generics, cast_methods);
    let try_tell_client = local_client(try_tell, actor, bombay, generics, try_tell_methods);
    quote! {
        #client

        impl #impl_generics ::core::clone::Clone for #local #ty_generics #where_clause {
            fn clone(&self) -> Self {
                Self {
                    local: ::core::clone::Clone::clone(&self.local),
                }
            }
        }

        impl #impl_generics ::core::convert::AsRef<#bombay::LocalClient<#actor>> for #local #ty_generics #where_clause {
            fn as_ref(&self) -> &#bombay::LocalClient<#actor> {
                &self.local
            }
        }

        #forward_client

        impl #impl_generics #bombay::ForwardCalls for #actor #where_clause {
            type ForwardClient = #forward #ty_generics;
        }

        #cast_client

        impl #impl_generics #bombay::CastCalls for #actor #where_clause {
            type CastClient = #cast #ty_generics;
        }

        #try_tell_client

        impl #impl_generics #bombay::TryTellCalls for #actor #where_clause {
            type TryTellClient = #try_tell #ty_generics;
        }
    }
}
