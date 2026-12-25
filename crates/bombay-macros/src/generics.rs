//! Generic method-actor parameters: the `'static` rule, concrete remote wire
//! types, and the one `where` clause every generated local item shares.

use proc_macro2::{Span, TokenStream as TokenStream2, TokenTree};
use quote::{ToTokens, quote};
use syn::{Error, GenericParam, Generics, Ident, Result, Type, WhereClause, parse_quote};

use crate::method::{AnswerShape, CallMethod};

const NOT_STATIC: &str = "a method-call actor must be 'static; remove lifetime parameters";

const NOT_CONCRETE: &str = "remote actor wire arguments and outputs must be concrete types so peers agree on one wire schema for this protocol; keep generic parameters for actor state and dependencies";

/// The type and const parameters of one method-actor `impl`, with the
/// generated items' shared `where` clause.
pub(crate) struct ActorGenerics {
    /// The authored generics, whose `where` clause carries every generated bound.
    pub(crate) generics: Generics,
    /// The authored generics without bounds, defaults or `where` clause.
    pub(crate) unbounded: Generics,
    /// Every type and const parameter name.
    names: Vec<Ident>,
    /// Type parameter names, which the hidden call variant carries.
    pub(crate) type_params: Vec<Ident>,
}

impl ActorGenerics {
    pub(crate) fn new(generics: &Generics) -> Result<Self> {
        if let Some(lifetime) = generics.lifetimes().next() {
            return Err(Error::new_spanned(lifetime, NOT_STATIC));
        }
        let type_params: Vec<Ident> = generics.type_params().map(|p| p.ident.clone()).collect();
        let names = type_params
            .iter()
            .cloned()
            .chain(generics.const_params().map(|p| p.ident.clone()))
            .collect();
        let mut unbounded = Generics::default();
        for param in &generics.params {
            unbounded.params.push(match param {
                GenericParam::Type(param) => {
                    let ident = &param.ident;
                    parse_quote!(#ident)
                }
                GenericParam::Const(param) => {
                    let (ident, ty) = (&param.ident, &param.ty);
                    parse_quote!(const #ident: #ty)
                }
                GenericParam::Lifetime(_) => unreachable!("lifetime parameters were rejected"),
            });
        }
        Ok(Self {
            generics: generics.clone(),
            unbounded,
            names,
            type_params,
        })
    }

    pub(crate) fn is_generic(&self) -> bool {
        !self.generics.params.is_empty()
    }

    /// Whether `ty` names one of this impl's type or const parameters.
    pub(crate) fn mentions(&self, ty: &Type) -> bool {
        fn scan(tokens: TokenStream2, names: &[Ident]) -> bool {
            tokens.into_iter().any(|token| match token {
                TokenTree::Ident(ident) => names.contains(&ident),
                TokenTree::Group(group) => scan(group.stream(), names),
                TokenTree::Punct(_) | TokenTree::Literal(_) => false,
            })
        }
        scan(ty.to_token_stream(), &self.names)
    }

    /// Refuse a remote wire argument, route key or output that names a
    /// generic parameter.
    pub(crate) fn require_concrete_wire(&self, calls: &[CallMethod<'_>]) -> Result<()> {
        for call in calls {
            if let Some(param) = call.wire_params().find(|param| self.mentions(&param.ty)) {
                return Err(Error::new_spanned(&param.ty, NOT_CONCRETE));
            }
            if self.mentions(&call.output) {
                return Err(Error::new_spanned(&call.output, NOT_CONCRETE));
            }
        }
        Ok(())
    }

    /// Extend the authored `where` clause with every bound the generated
    /// local items need. A non-generic actor keeps its authored clause.
    pub(crate) fn bind(&mut self, actor: &Type, calls: &[CallMethod<'_>]) {
        if !self.is_generic() {
            return;
        }
        let mut predicates: Vec<TokenStream2> = self
            .type_params
            .iter()
            .map(|param| quote!(#param: 'static))
            .collect();
        predicates.push(quote!(#actor: ::core::marker::Send + 'static));
        if calls.iter().any(|call| call.shape == AnswerShape::Effect) {
            predicates.push(quote!(#actor: ::core::clone::Clone + ::core::marker::Sync));
        }
        for call in calls {
            for ty in call
                .params
                .iter()
                .map(|param| &param.ty)
                .chain(core::iter::once(&call.output))
                .filter(|ty| self.mentions(ty))
            {
                predicates.push(quote!(#ty: ::core::marker::Send + 'static));
            }
        }
        let clause: &mut WhereClause = self.generics.make_where_clause();
        for predicate in predicates {
            clause.predicates.push(parse_quote!(#predicate));
        }
    }

    /// The hidden uninhabited call variant that uses every type parameter.
    pub(crate) fn phantom_variant(&self) -> Option<TokenStream2> {
        let params = &self.type_params;
        (!params.is_empty()).then(|| {
            quote! {
                __BombayPhantom(
                    ::core::convert::Infallible,
                    ::core::marker::PhantomData<fn() -> (#(#params,)*)>,
                )
            }
        })
    }
}

/// The binding of the uninhabited value in the hidden call variant.
pub(crate) fn never_binding() -> Ident {
    Ident::new("__bombay_never", Span::mixed_site())
}
