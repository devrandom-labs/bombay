//! The `#[bombay(...)]` entries of actor methods and their parameters.

use proc_macro2::Span;
use syn::meta::ParseNestedMeta;
use syn::spanned::Spanned;
use syn::{Attribute, Error, ExprPath, FnArg, ImplItem, ImplItemFn, LitStr, Result, Token};

use crate::method::{MethodMutability, MethodPermission, is_call_method};

/// The mailbox lane one method's calls travel on.
#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(crate) enum CallPriority {
    High,
    #[default]
    Normal,
}

/// What one method's calls do to the actor's stash.
#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(crate) enum StashRole {
    /// `unstash_all`: run the call, then replay every held one.
    Release,
    /// `bypass_stash`: run the call whether or not the actor is ready, and
    /// leave the held ones alone.
    Bypass,
    /// Run the call, or hold it while the actor is not ready for it.
    #[default]
    Hold,
}

pub(crate) fn item_attrs(item: &ImplItem) -> Option<&[Attribute]> {
    match item {
        ImplItem::Const(item) => Some(&item.attrs),
        ImplItem::Fn(item) => Some(&item.attrs),
        ImplItem::Type(item) => Some(&item.attrs),
        ImplItem::Macro(item) => Some(&item.attrs),
        _ => None,
    }
}

pub(crate) fn reject_bombay_attrs(items: &[ImplItem], message: &str) -> Result<()> {
    for item in items {
        if let Some(attrs) = item_attrs(item)
            && let Some(attr) = attrs.iter().find(|attr| attr.path().is_ident("bombay"))
        {
            return Err(Error::new_spanned(attr, message));
        }
        if let ImplItem::Fn(method) = item {
            for input in &method.sig.inputs {
                if let FnArg::Typed(typed) = input
                    && let Some(attr) = typed
                        .attrs
                        .iter()
                        .find(|attr| attr.path().is_ident("bombay"))
                {
                    return Err(Error::new_spanned(attr, message));
                }
            }
        }
    }
    Ok(())
}

const METHOD_ATTR_EXPECTED: &str = "expected `permission = \"send\" | \"stop\" | \"administer\"`, `read_only`, `mutating`, `priority = \"high\" | \"normal\"`, `batch`, `flow_key = path`, `unstash_all`, or `bypass_stash`";

/// The entries that describe a method to peers and mean nothing on one node.
const REMOTE_ONLY: [&str; 3] = ["permission", "read_only", "mutating"];

/// The method-level `#[bombay(...)]` entries of one actor method.
#[derive(Default)]
pub(crate) struct MethodAttrs {
    pub(crate) permission: Option<MethodPermission>,
    pub(crate) mutability: Option<DeclaredMutability>,
    pub(crate) priority: Option<CallPriority>,
    pub(crate) batch: Option<BatchAttr>,
    pub(crate) stash: StashRole,
    pub(crate) flow_key: Option<FlowKeyAttr>,
}

/// A method-level `flow_key = path` entry and where it was written.
#[derive(Clone)]
pub(crate) struct FlowKeyAttr {
    pub(crate) span: Span,
    /// Reads the key from the method's one argument.
    pub(crate) extract: ExprPath,
}

/// A `read_only` or `mutating` entry and where it was written.
#[derive(Clone, Copy)]
pub(crate) struct DeclaredMutability {
    pub(crate) mutability: MethodMutability,
    pub(crate) span: Span,
}

/// A `batch` or `batch = path` entry and where it was written.
pub(crate) struct BatchAttr {
    pub(crate) span: Span,
    pub(crate) select: Option<ExprPath>,
}

impl MethodAttrs {
    fn parse(&mut self, attr: &Attribute, is_remote: bool) -> Result<()> {
        let mut entries = 0_usize;
        attr.parse_nested_meta(|meta| {
            entries += 1;
            if !is_remote && REMOTE_ONLY.iter().any(|entry| meta.path.is_ident(entry)) {
                return Err(Error::new_spanned(
                    attr,
                    "`#[bombay(permission = ...)]` requires `#[bombay::actor(remote)]`",
                ));
            }
            if meta.path.is_ident("read_only") {
                self.declare(&meta, MethodMutability::ReadOnly)
            } else if meta.path.is_ident("mutating") {
                self.declare(&meta, MethodMutability::Mutating)
            } else if meta.path.is_ident("permission") {
                self.parse_permission(attr, &meta)
            } else if meta.path.is_ident("priority") {
                self.parse_priority(&meta)
            } else if meta.path.is_ident("batch") {
                self.parse_batch(&meta)
            } else if meta.path.is_ident("unstash_all") {
                self.pass_stash(&meta, StashRole::Release)
            } else if meta.path.is_ident("bypass_stash") {
                self.pass_stash(&meta, StashRole::Bypass)
            } else if meta.path.is_ident("flow_key") {
                self.parse_flow_key(&meta)
            } else {
                Err(meta.error(format!(
                    "unknown `#[bombay(...)]` attribute; {METHOD_ATTR_EXPECTED}"
                )))
            }
        })?;
        if entries == 0 {
            return Err(Error::new_spanned(
                attr,
                format!("empty `#[bombay(...)]` attribute; {METHOD_ATTR_EXPECTED}"),
            ));
        }
        Ok(())
    }

    fn declare(&mut self, meta: &ParseNestedMeta<'_>, declared: MethodMutability) -> Result<()> {
        match self.mutability {
            Some(existing) if existing.mutability == declared => {
                Err(meta.error("duplicate `read_only` or `mutating` entry in `#[bombay(...)]`"))
            }
            Some(_) => {
                Err(meta
                    .error("a remote actor method is either `read_only` or `mutating`, not both"))
            }
            None => {
                self.mutability = Some(DeclaredMutability {
                    mutability: declared,
                    span: meta.path.span(),
                });
                Ok(())
            }
        }
    }

    fn parse_permission(&mut self, attr: &Attribute, meta: &ParseNestedMeta<'_>) -> Result<()> {
        if self.permission.is_some() {
            return Err(Error::new_spanned(
                attr,
                "duplicate `#[bombay(permission = ...)]` attribute on this method",
            ));
        }
        let literal: LitStr = meta.value()?.parse()?;
        self.permission = Some(match literal.value().as_str() {
            "send" => MethodPermission::Send,
            "stop" => MethodPermission::Stop,
            "administer" => MethodPermission::Administer,
            _ => {
                return Err(Error::new_spanned(
                    literal,
                    "unknown operation permission; expected `\"send\"`, `\"stop\"`, or `\"administer\"`",
                ));
            }
        });
        Ok(())
    }

    fn parse_priority(&mut self, meta: &ParseNestedMeta<'_>) -> Result<()> {
        if self.priority.is_some() {
            return Err(meta.error("duplicate `priority` entry in `#[bombay(...)]`"));
        }
        let literal: LitStr = meta.value()?.parse()?;
        self.priority = Some(match literal.value().as_str() {
            "high" => CallPriority::High,
            "normal" => CallPriority::Normal,
            _ => {
                return Err(Error::new_spanned(
                    literal,
                    "unknown call priority; expected `\"high\"` or `\"normal\"`",
                ));
            }
        });
        Ok(())
    }

    fn parse_batch(&mut self, meta: &ParseNestedMeta<'_>) -> Result<()> {
        if self.batch.is_some() {
            return Err(meta.error("duplicate `batch` entry in `#[bombay(...)]`"));
        }
        let select = if meta.input.peek(Token![=]) {
            Some(meta.value()?.parse()?)
        } else {
            None
        };
        self.batch = Some(BatchAttr {
            span: meta.path.span(),
            select,
        });
        Ok(())
    }

    fn pass_stash(&mut self, meta: &ParseNestedMeta<'_>, role: StashRole) -> Result<()> {
        if self.stash == StashRole::Hold {
            self.stash = role;
            Ok(())
        } else if self.stash == role {
            Err(meta.error("duplicate `unstash_all` or `bypass_stash` entry in `#[bombay(...)]`"))
        } else {
            Err(meta.error(
                "a method either releases the stash with `unstash_all` or passes it with `bypass_stash`, not both",
            ))
        }
    }

    fn parse_flow_key(&mut self, meta: &ParseNestedMeta<'_>) -> Result<()> {
        if self.flow_key.is_some() {
            return Err(meta.error("duplicate `flow_key` entry in `#[bombay(...)]`"));
        }
        if !meta.input.peek(Token![=]) {
            return Err(meta.error(
                "mark the key parameter itself with `#[bombay(flow_key)]`, or name a function of this impl: `flow_key = Self::tenant`",
            ));
        }
        self.flow_key = Some(FlowKeyAttr {
            span: meta.path.span(),
            extract: meta.value()?.parse()?,
        });
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ParsedParamAttr {
    Context(Span),
    RouteKey(Span),
}

/// The `#[bombay(...)]` entries of one parameter.
#[derive(Clone, Copy, Default)]
pub(crate) struct ParamAttrs {
    pub(crate) role: Option<ParsedParamAttr>,
    /// `flow_key`: this argument names the flow of the call.
    pub(crate) flow_key: Option<Span>,
}

impl ParamAttrs {
    /// Where the first entry was written.
    pub(crate) fn span(&self) -> Option<Span> {
        self.role
            .map(|(ParsedParamAttr::Context(span) | ParsedParamAttr::RouteKey(span))| span)
            .or(self.flow_key)
    }

    fn parse(&mut self, attr: &Attribute, is_remote: bool) -> Result<()> {
        let mut entries = 0_usize;
        attr.parse_nested_meta(|meta| {
            entries += 1;
            if meta.path.is_ident("flow_key") {
                if self.flow_key.is_some() {
                    return Err(meta.error("duplicate entry in parameter `#[bombay(...)]`"));
                }
                self.flow_key = Some(meta.path.span());
                return Ok(());
            }
            let role = if meta.path.is_ident("context") {
                ParsedParamAttr::Context(meta.path.span())
            } else if meta.path.is_ident("route_key") {
                ParsedParamAttr::RouteKey(meta.path.span())
            } else {
                return Err(meta.error(format!(
                    "unknown parameter `#[bombay(...)]` attribute; {PARAM_ATTR_EXPECTED}"
                )));
            };
            if !is_remote {
                return Err(meta.error(
                    "parameter `context` and `route_key` attributes require `#[bombay::actor(remote)]`",
                ));
            }
            if self.role.is_some() {
                return Err(meta.error("duplicate entry in parameter `#[bombay(...)]`"));
            }
            self.role = Some(role);
            Ok(())
        })?;
        if entries == 0 {
            return Err(Error::new_spanned(
                attr,
                format!("empty parameter `#[bombay(...)]` attribute; {PARAM_ATTR_EXPECTED}"),
            ));
        }
        Ok(())
    }
}

const PARAM_ATTR_EXPECTED: &str = "expected `context`, `route_key`, or `flow_key`";

pub(crate) struct ExtractedMethodMeta {
    pub(crate) attrs: MethodAttrs,
    pub(crate) param_attrs: Vec<ParamAttrs>,
}

fn reject_non_call_bombay_attrs(method: &ImplItemFn) -> Result<()> {
    if let Some(attr) = method
        .attrs
        .iter()
        .find(|attr| attr.path().is_ident("bombay"))
    {
        return Err(Error::new_spanned(
            attr,
            "`#[bombay(...)]` applies only to `&self` or `&mut self` methods of a method actor",
        ));
    }
    for input in &method.sig.inputs {
        if let FnArg::Typed(typed) = input
            && let Some(attr) = typed
                .attrs
                .iter()
                .find(|attr| attr.path().is_ident("bombay"))
        {
            return Err(Error::new_spanned(
                attr,
                "`#[bombay(...)]` parameter attributes apply only to `&self` or `&mut self` methods",
            ));
        }
    }
    Ok(())
}

fn extract_param_attrs(method: &mut ImplItemFn, is_remote: bool) -> Result<Vec<ParamAttrs>> {
    let mut param_attrs = Vec::new();
    for input in method.sig.inputs.iter_mut().skip(1) {
        let mut found = ParamAttrs::default();
        if let FnArg::Typed(typed) = input {
            for attr in &typed.attrs {
                if attr.path().is_ident("bombay") {
                    found.parse(attr, is_remote)?;
                }
            }
            typed.attrs.retain(|attr| !attr.path().is_ident("bombay"));
        }
        param_attrs.push(found);
    }
    Ok(param_attrs)
}

pub(crate) fn extract_method_meta(
    items: &mut [ImplItem],
    is_remote: bool,
) -> Result<Vec<Option<ExtractedMethodMeta>>> {
    let mut metas = Vec::with_capacity(items.len());
    for item in items {
        let ImplItem::Fn(method) = item else {
            if let Some(attrs) = item_attrs(item)
                && let Some(attr) = attrs.iter().find(|attr| attr.path().is_ident("bombay"))
            {
                return Err(Error::new_spanned(
                    attr,
                    "`#[bombay(...)]` applies only to `&self` or `&mut self` methods of a method actor",
                ));
            }
            metas.push(None);
            continue;
        };
        if !is_call_method(method) {
            reject_non_call_bombay_attrs(method)?;
            metas.push(None);
            continue;
        }
        let mut attrs = MethodAttrs::default();
        for attr in method
            .attrs
            .iter()
            .filter(|attr| attr.path().is_ident("bombay"))
        {
            attrs.parse(attr, is_remote)?;
        }
        method.attrs.retain(|attr| !attr.path().is_ident("bombay"));
        let param_attrs = extract_param_attrs(method, is_remote)?;
        metas.push(Some(ExtractedMethodMeta { attrs, param_attrs }));
    }
    Ok(metas)
}
