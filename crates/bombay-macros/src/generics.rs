//! Generic method-actor parameters: the `'static` rule, concrete remote wire
//! types, and the one `where` clause every generated local item shares.

use proc_macro2::{Span, TokenStream as TokenStream2, TokenTree};
use quote::{ToTokens, quote};
use syn::punctuated::Punctuated;
use syn::{
    AngleBracketedGenericArguments, Error, GenericArgument, GenericParam, Generics, Ident, Path,
    PathArguments, Result, ReturnType, Token, TraitBound, Type, TypeParam, TypeParamBound,
    WhereClause, WherePredicate, parse_quote,
};

use crate::method::{AnswerShape, CallMethod};

const NOT_STATIC: &str = "a method-call actor must be 'static; remove lifetime parameters";

const NOT_CONCRETE: &str = "remote actor wire arguments and outputs must be concrete types so peers agree on one wire schema for this protocol; keep generic parameters for actor state and dependencies";

/// The type and const parameters of one method-actor `impl`, with the
/// generated items' shared `where` clause.
pub(crate) struct ActorGenerics {
    /// The authored generics, whose `where` clause carries every generated bound.
    pub(crate) generics: Generics,
    /// The authored generics without defaults, `where` clause or any bound but
    /// a relaxed `?Sized`.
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
                    let relaxed = relaxed_bounds(param, generics.where_clause.as_ref());
                    if relaxed.is_empty() {
                        parse_quote!(#ident)
                    } else {
                        parse_quote!(#ident: #(#relaxed)+*)
                    }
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
    ///
    /// Only the first segment of an unqualified path can name a parameter, so
    /// `api::State` never names the parameter `State`.
    pub(crate) fn mentions(&self, ty: &Type) -> bool {
        match ty {
            Type::Path(path) => {
                let names_parameter = path.qself.is_none()
                    && path.path.leading_colon.is_none()
                    && path
                        .path
                        .segments
                        .first()
                        .is_some_and(|segment| self.names.contains(&segment.ident));
                names_parameter
                    || path
                        .qself
                        .as_ref()
                        .is_some_and(|qualified| self.mentions(&qualified.ty))
                    || self.path_arguments_mention(&path.path)
            }
            Type::Array(array) => {
                self.mentions(&array.elem) || self.tokens_mention(array.len.to_token_stream())
            }
            Type::Group(group) => self.mentions(&group.elem),
            Type::Paren(paren) => self.mentions(&paren.elem),
            Type::Ptr(pointer) => self.mentions(&pointer.elem),
            Type::Reference(reference) => self.mentions(&reference.elem),
            Type::Slice(slice) => self.mentions(&slice.elem),
            Type::Tuple(tuple) => tuple.elems.iter().any(|element| self.mentions(element)),
            Type::FnPtr(function) => {
                function.inputs.iter().any(|input| self.mentions(&input.ty))
                    || self.return_mentions(&function.output)
            }
            Type::TraitObject(object) => self.bounds_mention(&object.bounds),
            Type::ImplTrait(opaque) => self.bounds_mention(&opaque.bounds),
            // A type macro or uninterpreted tokens may expand to a parameter.
            other => self.tokens_mention(other.to_token_stream()),
        }
    }

    fn path_arguments_mention(&self, path: &Path) -> bool {
        path.segments
            .iter()
            .any(|segment| match &segment.arguments {
                PathArguments::None => false,
                PathArguments::AngleBracketed(generic) => self.arguments_mention(generic),
                PathArguments::Parenthesized(call) => {
                    call.inputs.iter().any(|input| self.mentions(&input.ty))
                        || self.return_mentions(&call.output)
                }
            })
    }

    fn arguments_mention(&self, generic: &AngleBracketedGenericArguments) -> bool {
        let associated = |generics: &Option<AngleBracketedGenericArguments>| {
            generics
                .as_ref()
                .is_some_and(|generic| self.arguments_mention(generic))
        };
        generic.args.iter().any(|argument| match argument {
            GenericArgument::Lifetime(_) => false,
            GenericArgument::Type(ty) => self.mentions(ty),
            GenericArgument::AssocType(binding) => {
                associated(&binding.generics) || self.mentions(&binding.ty)
            }
            GenericArgument::AssocConst(binding) => {
                associated(&binding.generics)
                    || self.tokens_mention(binding.value.to_token_stream())
            }
            GenericArgument::Constraint(constraint) => {
                associated(&constraint.generics) || self.bounds_mention(&constraint.bounds)
            }
            // A const expression: any identifier in it can name a parameter.
            other => self.tokens_mention(other.to_token_stream()),
        })
    }

    fn bounds_mention(&self, bounds: &Punctuated<TypeParamBound, Token![+]>) -> bool {
        bounds.iter().any(|bound| match bound {
            TypeParamBound::Trait(bound) => self.path_arguments_mention(&bound.path),
            TypeParamBound::Lifetime(_) => false,
            other => self.tokens_mention(other.to_token_stream()),
        })
    }

    fn return_mentions(&self, output: &ReturnType) -> bool {
        matches!(output, ReturnType::Type(_, ty) if self.mentions(ty))
    }

    /// Const expressions and uninterpreted tokens: any matching identifier.
    fn tokens_mention(&self, tokens: TokenStream2) -> bool {
        tokens.into_iter().any(|token| match token {
            TokenTree::Ident(ident) => self.names.contains(&ident),
            TokenTree::Group(group) => self.tokens_mention(group.stream()),
            TokenTree::Punct(_) | TokenTree::Literal(_) => false,
        })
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
                .chain(call.batch.as_ref().map(|batch| &batch.partition))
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

    /// The hidden uninhabited call variant that uses every type parameter,
    /// each behind its own `PhantomData` because it may be `?Sized`.
    pub(crate) fn phantom_variant(&self) -> Option<TokenStream2> {
        let params = &self.type_params;
        (!params.is_empty()).then(|| {
            quote! {
                __BombayPhantom(
                    ::core::convert::Infallible,
                    ::core::marker::PhantomData<fn() -> (#(::core::marker::PhantomData<#params>,)*)>,
                )
            }
        })
    }
}

/// The `?Sized` bounds of `param`, inline or in the `where` clause.
fn relaxed_bounds<'a>(
    param: &'a TypeParam,
    clause: Option<&'a WhereClause>,
) -> Vec<&'a TraitBound> {
    let predicates = clause
        .into_iter()
        .flat_map(|clause| &clause.predicates)
        .filter_map(|predicate| match predicate {
            WherePredicate::Type(predicate) => match &predicate.bounded_ty {
                Type::Path(path) if path.qself.is_none() && path.path.is_ident(&param.ident) => {
                    Some(&predicate.bounds)
                }
                _ => None,
            },
            _ => None,
        });
    core::iter::once(&param.bounds)
        .chain(predicates)
        .flatten()
        .filter_map(|bound| match bound {
            TypeParamBound::Trait(bound) if bound.maybe.is_some() => Some(bound),
            _ => None,
        })
        .collect()
}

/// The binding of the uninhabited value in the hidden call variant.
pub(crate) fn never_binding() -> Ident {
    Ident::new("__bombay_never", Span::mixed_site())
}
