//! Local method-actor clients: `Client`, `ForwardClient`, `CastClient`, and `TryTellClient`.

use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::quote;
use syn::{Ident, Type};

use crate::generics::ActorGenerics;
use crate::method::{AnswerShape, CallMethod, documentation};

fn client_method_tokens(
    call: &CallMethod<'_>,
    bombay: &TokenStream2,
    reply: &Ident,
) -> TokenStream2 {
    let name = &call.method.sig.ident;
    let visibility = &call.method.vis;
    let conditions = &call.conditions;
    let docs = documentation(&call.method.attrs);
    let arguments: Vec<&Ident> = call.params.iter().map(|p| p.ident).collect();
    let argument_types: Vec<&Type> = call.params.iter().map(|p| &p.ty).collect();
    let output = &call.output;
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
            self.local
                .call_method(move |#reply| __BombayCall::#name(#(#arguments,)* #reply))
                .await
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
    let arguments: Vec<&Ident> = call.params.iter().map(|p| p.ident).collect();
    let argument_types: Vec<&Type> = call.params.iter().map(|p| &p.ty).collect();
    let output = &call.output;
    quote! {
        #(#conditions)*
        #[allow(dead_code, reason = "the forward client mirrors every actor method")]
        #visibility fn #name(
            &self
            #(, #arguments: #argument_types)*,
            #forwarded_reply: #bombay::ReplyHandle<#output>,
        ) -> #bombay::Answer {
            self.local
                .deliver_with_reply(#forwarded_reply, move |#reply| {
                    __BombayCall::#name(#(#arguments,)* #reply)
                })
        }
    }
}

fn cast_method_tokens(call: &CallMethod<'_>, bombay: &TokenStream2) -> TokenStream2 {
    let name = &call.method.sig.ident;
    let visibility = &call.method.vis;
    let conditions = &call.conditions;
    let arguments: Vec<&Ident> = call.params.iter().map(|p| p.ident).collect();
    let argument_types: Vec<&Type> = call.params.iter().map(|p| &p.ty).collect();
    quote! {
        #(#conditions)*
        #[allow(dead_code, reason = "the cast client mirrors every unit-output actor method")]
        #visibility fn #name(
            &self
            #(, #arguments: #argument_types)*
        ) -> #bombay::Answer {
            self.local
                .deliver(__BombayCall::#name(#(#arguments,)* #bombay::CallReply::detached()))
        }
    }
}

fn try_tell_method_tokens(call: &CallMethod<'_>, bombay: &TokenStream2) -> TokenStream2 {
    let name = &call.method.sig.ident;
    let visibility = &call.method.vis;
    let conditions = &call.conditions;
    let docs = documentation(&call.method.attrs);
    let arguments: Vec<&Ident> = call.params.iter().map(|p| p.ident).collect();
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

/// The local async client (`Client`), non-blocking reply-delegation client (`ForwardClient`),
/// fire-and-forget unit-method client (`CastClient`), and synchronous unit-method attempt
/// client (`TryTellClient`).
pub(crate) fn client(
    calls: &[CallMethod<'_>],
    actor: &Type,
    bombay: &TokenStream2,
    reply: &Ident,
    generics: &ActorGenerics,
) -> TokenStream2 {
    let (impl_generics, ty_generics, where_clause) = generics.generics.split_for_impl();
    let forwarded_reply = Ident::new("__bombay_forwarded_reply", Span::mixed_site());
    let methods = calls
        .iter()
        .map(|call| client_method_tokens(call, bombay, reply));
    let forward_methods = calls
        .iter()
        .map(|call| forward_method_tokens(call, bombay, reply, &forwarded_reply));
    let cast_methods = calls
        .iter()
        .filter(|call| call.is_unit_output())
        .map(|call| cast_method_tokens(call, bombay));
    let try_tell_methods = calls
        .iter()
        .filter(|call| call.is_unit_output() && call.shape == AnswerShape::Immediate)
        .map(|call| try_tell_method_tokens(call, bombay));
    quote! {
        #[doc(hidden)]
        #[allow(missing_docs, reason = "generated client reached through `ActorRef`")]
        pub struct __BombayClient #impl_generics #where_clause {
            local: #bombay::LocalClient<#actor>,
        }

        impl #impl_generics ::core::clone::Clone for __BombayClient #ty_generics #where_clause {
            fn clone(&self) -> Self {
                Self {
                    local: ::core::clone::Clone::clone(&self.local),
                }
            }
        }

        impl #impl_generics ::core::convert::From<#bombay::LocalClient<#actor>> for __BombayClient #ty_generics #where_clause {
            fn from(local: #bombay::LocalClient<#actor>) -> Self {
                Self { local }
            }
        }

        impl #impl_generics ::core::convert::AsRef<#bombay::LocalClient<#actor>> for __BombayClient #ty_generics #where_clause {
            fn as_ref(&self) -> &#bombay::LocalClient<#actor> {
                &self.local
            }
        }

        impl #impl_generics __BombayClient #ty_generics #where_clause {
            #(#methods)*
        }

        #[doc(hidden)]
        #[allow(missing_docs, reason = "generated forward client reached through `ActorRef::forward`")]
        pub struct __BombayForwardClient #impl_generics #where_clause {
            local: #bombay::LocalClient<#actor>,
        }

        impl #impl_generics ::core::convert::From<#bombay::LocalClient<#actor>> for __BombayForwardClient #ty_generics #where_clause {
            fn from(local: #bombay::LocalClient<#actor>) -> Self {
                Self { local }
            }
        }

        impl #impl_generics __BombayForwardClient #ty_generics #where_clause {
            #(#forward_methods)*
        }

        impl #impl_generics #bombay::ForwardCalls for #actor #where_clause {
            type ForwardClient = __BombayForwardClient #ty_generics;
        }

        #[doc(hidden)]
        #[allow(missing_docs, reason = "generated cast client reached through `ActorRef::cast`")]
        pub struct __BombayCastClient #impl_generics #where_clause {
            #[allow(
                dead_code,
                reason = "value-returning actors project a zero-method cast client"
            )]
            local: #bombay::LocalClient<#actor>,
        }

        impl #impl_generics ::core::convert::From<#bombay::LocalClient<#actor>> for __BombayCastClient #ty_generics #where_clause {
            fn from(local: #bombay::LocalClient<#actor>) -> Self {
                Self { local }
            }
        }

        impl #impl_generics __BombayCastClient #ty_generics #where_clause {
            #(#cast_methods)*
        }

        impl #impl_generics #bombay::CastCalls for #actor #where_clause {
            type CastClient = __BombayCastClient #ty_generics;
        }

        #[doc(hidden)]
        #[allow(missing_docs, reason = "generated try-tell client reached through `ActorRef::try_tell`")]
        pub struct __BombayTryTellClient #impl_generics #where_clause {
            #[allow(
                dead_code,
                reason = "value-returning actors project a zero-method try-tell client"
            )]
            local: #bombay::LocalClient<#actor>,
        }

        impl #impl_generics ::core::convert::From<#bombay::LocalClient<#actor>> for __BombayTryTellClient #ty_generics #where_clause {
            fn from(local: #bombay::LocalClient<#actor>) -> Self {
                Self { local }
            }
        }

        impl #impl_generics __BombayTryTellClient #ty_generics #where_clause {
            #(#try_tell_methods)*
        }

        impl #impl_generics #bombay::TryTellCalls for #actor #where_clause {
            type TryTellClient = __BombayTryTellClient #ty_generics;
        }
    }
}
