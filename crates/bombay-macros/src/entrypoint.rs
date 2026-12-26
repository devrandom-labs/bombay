//! `#[bombay::main]` and `#[bombay::test]`: run an `async fn` on Bombay's host runtime.

use proc_macro2::{TokenStream, TokenTree};
use quote::{ToTokens, quote};
use syn::parse::{Parse, ParseStream};
use syn::{Block, Error, Expr, Ident, ItemFn, Result, ReturnType, Token, parse_quote};

/// Which entrypoint the attribute declares.
#[derive(Clone, Copy)]
pub(crate) enum Entrypoint {
    Main,
    Test,
}

/// The runtime an entrypoint's arguments select.
pub(crate) enum EntrypointRuntime {
    /// No argument: the entrypoint's own preset.
    Preset,
    CurrentThread,
    MultiThread,
    WorkerThreads(Box<Expr>),
}

impl Parse for EntrypointRuntime {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        let mut runtime = Self::Preset;
        while !input.is_empty() {
            let key: Ident = input.parse()?;
            runtime = match (key.to_string().as_str(), runtime) {
                ("current_thread", Self::Preset) => Self::CurrentThread,
                ("multi_thread", Self::Preset) => Self::MultiThread,
                ("worker_threads", Self::Preset | Self::MultiThread) => {
                    input.parse::<Token![=]>()?;
                    Self::WorkerThreads(Box::new(input.parse()?))
                }
                ("worker_threads", Self::CurrentThread) => {
                    return Err(Error::new(
                        key.span(),
                        "`current_thread` has no worker threads; remove one of the two arguments",
                    ));
                }
                ("current_thread" | "multi_thread" | "worker_threads", _) => {
                    return Err(Error::new(
                        key.span(),
                        "the runtime is already selected; write `current_thread`, `multi_thread`, or `multi_thread, worker_threads = N`",
                    ));
                }
                _ => {
                    return Err(Error::new(
                        key.span(),
                        "unknown runtime argument; expected `current_thread`, `multi_thread`, or `worker_threads = N`",
                    ));
                }
            };
            if !input.is_empty() {
                input.parse::<Token![,]>()?;
            }
        }
        Ok(runtime)
    }
}

impl EntrypointRuntime {
    fn config(&self, entrypoint: Entrypoint, bombay: &TokenStream) -> TokenStream {
        match (self, entrypoint) {
            (Self::Preset, Entrypoint::Main) => quote!(#bombay::RuntimeConfig::standard()),
            (Self::Preset, Entrypoint::Test) | (Self::CurrentThread, _) => {
                quote!(#bombay::RuntimeConfig::current_thread())
            }
            (Self::MultiThread, _) => quote!(#bombay::RuntimeConfig::multi_thread()),
            (Self::WorkerThreads(count), _) => quote! {
                #bombay::RuntimeConfig::worker_threads(const {
                    match ::core::num::NonZeroUsize::new(#count) {
                        ::core::option::Option::Some(count) => count,
                        ::core::option::Option::None => {
                            ::core::panic!("`worker_threads` must be at least 1")
                        }
                    }
                })
            },
        }
    }
}

/// The entrypoint's body as one future of its declared output.
///
/// An `async` block takes its output type from the first `return` or tail that
/// the compiler checks, so `Err(Box::new(error))` would not coerce to a boxed
/// trait object. A `return` that never runs states the declared type first.
fn typed_body(output: &ReturnType, body: &Block) -> TokenStream {
    let ReturnType::Type(_, output) = output else {
        return quote!(async move #body);
    };
    // A binding cannot name an opaque type; the body alone decides it.
    if names_opaque_type(output.to_token_stream()) {
        return quote!(async move #body);
    }
    quote! {
        async move {
            #[allow(
                unreachable_code,
                clippy::diverging_sub_expression,
                clippy::empty_loop,
                clippy::let_unit_value,
                clippy::needless_return,
                reason = "this return only declares the output type"
            )]
            if false {
                let declared: #output = loop {};
                return declared;
            }
            #body
        }
    }
}

fn names_opaque_type(tokens: TokenStream) -> bool {
    tokens.into_iter().any(|token| match token {
        TokenTree::Ident(ident) => ident == "impl",
        TokenTree::Group(group) => names_opaque_type(group.stream()),
        TokenTree::Punct(_) | TokenTree::Literal(_) => false,
    })
}

pub(crate) fn expand_entrypoint(
    entrypoint: Entrypoint,
    runtime: &EntrypointRuntime,
    mut function: ItemFn,
    bombay: &TokenStream,
) -> Result<TokenStream> {
    if function.sig.asyncness.take().is_none() {
        return Err(Error::new_spanned(
            function.sig.fn_token,
            "this attribute runs an `async fn`; add `async`",
        ));
    }
    let config = runtime.config(entrypoint, bombay);
    let body = typed_body(&function.sig.output, &function.block);
    let runner = match entrypoint {
        Entrypoint::Main => quote!(run_with),
        Entrypoint::Test => {
            // Last, so that a wrapper attribute below this one applies first.
            function
                .attrs
                .push(parse_quote!(#[::core::prelude::v1::test]));
            quote!(run_test_with)
        }
    };
    function.block = parse_quote!({ #bombay::#runner(#config, #body) });
    Ok(function.into_token_stream())
}

#[cfg(test)]
mod tests {
    use syn::parse_str;

    use super::*;

    fn expansion(entrypoint: Entrypoint, arguments: &str, function: ItemFn) -> String {
        let runtime: EntrypointRuntime = parse_str(arguments).expect("the arguments parse");
        expand_entrypoint(entrypoint, &runtime, function, &quote!(::actor_runtime))
            .expect("the entrypoint expands")
            .to_string()
    }

    fn rejection(arguments: &str) -> String {
        parse_str::<EntrypointRuntime>(arguments)
            .err()
            .expect("the arguments are rejected")
            .to_string()
    }

    #[test]
    fn main_defaults_to_the_standard_runtime_of_the_renamed_crate() {
        assert_eq!(
            expansion(
                Entrypoint::Main,
                "",
                parse_quote! { async fn main() -> u8 { 7 } }
            ),
            quote! {
                fn main() -> u8 {
                    ::actor_runtime::run_with(
                        ::actor_runtime::RuntimeConfig::standard(),
                        async move {
                            #[allow(
                                unreachable_code,
                                clippy::diverging_sub_expression,
                                clippy::empty_loop,
                                clippy::let_unit_value,
                                clippy::needless_return,
                                reason = "this return only declares the output type"
                            )]
                            if false {
                                let declared: u8 = loop {};
                                return declared;
                            }
                            { 7 }
                        }
                    )
                }
            }
            .to_string()
        );
    }

    #[test]
    fn test_defaults_to_the_current_thread_and_keeps_its_attributes() {
        assert_eq!(
            expansion(
                Entrypoint::Test,
                "",
                parse_quote! { #[ignore] async fn answers() {} }
            ),
            quote! {
                #[ignore]
                #[::core::prelude::v1::test]
                fn answers() {
                    ::actor_runtime::run_test_with(
                        ::actor_runtime::RuntimeConfig::current_thread(),
                        async move {}
                    )
                }
            }
            .to_string()
        );
    }

    #[test]
    fn an_opaque_output_is_left_to_the_body() {
        for output in [
            quote!(impl Send),
            quote!(Result<(), impl Send>),
            quote!((u8, impl Send)),
        ] {
            let expanded = expansion(
                Entrypoint::Main,
                "",
                parse_quote! { async fn main() -> #output { 7 } },
            );
            let body = quote!(async move { 7 }).to_string();
            assert!(expanded.contains(&body), "{expanded}");
        }
    }

    #[test]
    fn arguments_select_one_runtime_without_tokio_or_unwrap() {
        for (arguments, selected) in [
            ("current_thread", "RuntimeConfig :: current_thread ()"),
            ("multi_thread", "RuntimeConfig :: multi_thread ()"),
            ("worker_threads = 2", "NonZeroUsize :: new (2)"),
            (
                "multi_thread, worker_threads = 2,",
                "NonZeroUsize :: new (2)",
            ),
        ] {
            for entrypoint in [Entrypoint::Main, Entrypoint::Test] {
                let expanded =
                    expansion(entrypoint, arguments, parse_quote! { async fn entry() {} });
                assert!(expanded.contains(selected), "{arguments}: {expanded}");
                assert!(!expanded.contains("tokio"), "{expanded}");
                assert!(!expanded.contains("unwrap"), "{expanded}");
            }
        }
    }

    #[test]
    fn contradictory_repeated_and_unknown_arguments_are_rejected() {
        assert_eq!(
            rejection("current_thread, worker_threads = 2"),
            "`current_thread` has no worker threads; remove one of the two arguments"
        );
        for arguments in [
            "worker_threads = 2, current_thread",
            "worker_threads = 2, worker_threads = 3",
            "multi_thread, multi_thread",
            "multi_thread, current_thread",
        ] {
            assert_eq!(
                rejection(arguments),
                "the runtime is already selected; write `current_thread`, `multi_thread`, or `multi_thread, worker_threads = N`",
                "{arguments}"
            );
        }
        assert_eq!(
            rejection("flavor = \"current_thread\""),
            "unknown runtime argument; expected `current_thread`, `multi_thread`, or `worker_threads = N`"
        );
    }

    #[test]
    fn a_synchronous_function_is_rejected() {
        let error = expand_entrypoint(
            Entrypoint::Main,
            &EntrypointRuntime::Preset,
            parse_quote! { fn main() {} },
            &quote!(::bombay),
        )
        .expect_err("a synchronous entrypoint is rejected");
        assert_eq!(
            error.to_string(),
            "this attribute runs an `async fn`; add `async`"
        );
    }
}
