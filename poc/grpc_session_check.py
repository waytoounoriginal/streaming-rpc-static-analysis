#!/usr/bin/env python3
"""
grpc_session_check.py — Simplified 3-Tuple Clang AST Static Typestate Checker for gRPC Streaming

Architecture (Total Lifecycle DFSM + Eager Outcome Splitting + 5-Channel Transfer):
1. Compiles/ingests binary session type DFSM and completes it with explicit lifecycle
   states (__NULL__, __ABORT__, __CLEANUP__, __DONE__, optional __WCLOSED / __EOS_NORM)
   so all stream semantics live inside one transition relation `delta`.
2. Evaluates statements over a minimal 3-tuple abstract configuration:
       c = (stream_states, payload_states, scalar_vars)
   using eager dual-outcome splitting on observed I/O booleans and exact 5-channel
   control-flow transfer (normal, return, throw, break, continue) with block-exit scoping.
"""

from dataclasses import dataclass, field
import json
from pathlib import Path
import subprocess
import sys
from typing import Dict, List, Optional, Set, Tuple

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")


NULL_STATE = "__NULL__"
ABORT_STATE = "__ABORT__"
CLEANUP_STATE = "__CLEANUP__"
DONE_STATE = "__DONE__"


@dataclass
class AbstractState:
    """Minimal 3-tuple abstract configuration c = (mu_s, mu_p, mu_v)."""
    stream_states: Dict[str, str] = field(default_factory=dict)
    payload_states: Dict[str, Dict[str, int]] = field(default_factory=dict)
    scalar_vars: Dict[str, str] = field(default_factory=dict)

    def clone(self) -> "AbstractState":
        return AbstractState(
            stream_states=dict(self.stream_states),
            payload_states={k: dict(v) for k, v in self.payload_states.items()},
            scalar_vars=dict(self.scalar_vars),
        )

    def freeze_key(self) -> tuple:
        return (
            tuple(sorted(self.stream_states.items())),
            tuple((m, tuple(sorted(g.items()))) for m, g in sorted(self.payload_states.items())),
            tuple(sorted(self.scalar_vars.items())),
        )


@dataclass
class WalkResult:
    """Exact 5-channel transfer result W = (W_normal, W_return, W_throw, W_break, W_continue)."""
    fallthrough: List[AbstractState]
    return_exits: List[AbstractState] = field(default_factory=list)
    throw_exits: List[AbstractState] = field(default_factory=list)
    break_exits: List[AbstractState] = field(default_factory=list)
    continue_exits: List[AbstractState] = field(default_factory=list)

    @property
    def terminated(self) -> bool:
        return len(self.fallthrough) == 0


def dedup_states(states: List[AbstractState]) -> List[AbstractState]:
    """Deduplicates reachable configurations while preserving deterministic order."""
    seen: Set[tuple] = set()
    out: List[AbstractState] = []
    for st in states:
        k = st.freeze_key()
        if k not in seen:
            seen.add(k)
            out.append(st)
    return out


def _add_tr(state_dict: dict, op: str, outcome: Optional[str], target: str,
            guard: Optional[dict] = None, advisory: Optional[str] = None):
    tr = {"op": op, "outcome": outcome, "target": target, "guard": guard}
    if advisory:
        tr["advisory"] = advisory
    if tr not in state_dict["transitions"]:
        state_dict["transitions"].append(tr)


def complete_lifecycle_dfsm(
    base_states: Dict[str, dict],
    protocol: dict,
    initial_state: str,
) -> Tuple[Dict[str, dict], Set[str], Dict[str, str]]:
    """
    Totalizes a base protocol DFSM with explicit gRPC lifecycle, failure, cancellation,
    optional-read conditional advisory, WriteLast, and server IsCancelled states.

    Returns (completed_states, completed_terminal_states, state_eos_modes).
    """
    role = protocol.get("role", "client")
    rpc_type = protocol.get("rpc_type", "BIDIRECTIONAL_STREAMING")
    is_default_l1 = bool(protocol.get("is_default_level1", False))

    states: Dict[str, dict] = {
        k: {
            "description": v.get("description", k),
            "terminal": bool(v.get("terminal", False)),
            "transitions": [dict(t) for t in v.get("transitions", [])],
        }
        for k, v in base_states.items()
    }
    eos_modes: Dict[str, str] = {}

    states[NULL_STATE] = {"description": "Null / reset stream handle", "terminal": True, "transitions": []}
    states[ABORT_STATE] = {"description": "Valid transport-abort state (F_abort)", "terminal": True, "transitions": []}
    states[DONE_STATE] = {"description": "Finalized / closed stream state", "terminal": True, "transitions": []}

    if role == "client":
        _add_tr(states[ABORT_STATE], "WritesDone", "ok", ABORT_STATE)
        _add_tr(states[ABORT_STATE], "WritesDone", "fail", ABORT_STATE)
        _add_tr(states[ABORT_STATE], "Read", "ok", ABORT_STATE)
        _add_tr(states[ABORT_STATE], "Read", "eos", ABORT_STATE)
        _add_tr(states[ABORT_STATE], "TryCancel", "ok", ABORT_STATE)
        _add_tr(states[ABORT_STATE], "Finish", "OK", DONE_STATE)
        _add_tr(states[ABORT_STATE], "Reset", "ok", NULL_STATE)
        _add_tr(states[DONE_STATE], "Reset", "ok", NULL_STATE)

        states[CLEANUP_STATE] = {"description": "Cancelled / premature EOS cleanup drain", "terminal": False, "transitions": []}
        _add_tr(states[CLEANUP_STATE], "Read", "ok", CLEANUP_STATE)
        _add_tr(states[CLEANUP_STATE], "Read", "eos", CLEANUP_STATE)
        _add_tr(states[CLEANUP_STATE], "Finish", "OK", DONE_STATE)
        _add_tr(states[CLEANUP_STATE], "TryCancel", "ok", CLEANUP_STATE)

        # Distinguish unread vs partial-read ReceiveComplete for default Level-1 Finish() warnings
        if is_default_l1 and rpc_type != "CLIENT_STREAMING":
            split_targets = [
                q for q, d in list(states.items())
                if q not in (NULL_STATE, ABORT_STATE, DONE_STATE, CLEANUP_STATE)
                and not d["terminal"]
                and any(t["op"] == "Finish" for t in d["transitions"])
                and any(t["op"] == "Read" and t.get("outcome") == "ok" for t in d["transitions"])
            ]
            for q in split_targets:
                pr_state = f"{q}__PARTIAL_READ"
                states[pr_state] = {
                    "description": f"{q} after Read(ok)",
                    "terminal": False,
                    "transitions": [dict(t) for t in states[q]["transitions"]],
                }
                for tr in states[q]["transitions"]:
                    if tr["op"] == "Read" and tr.get("outcome") == "ok" and tr["target"] == q:
                        tr["target"] = pr_state
                    elif tr["op"] == "Finish":
                        tr["advisory"] = (
                            f"CONDITIONAL_VERIFICATION: Finish() called in state '{q}' with "
                            f"ReceiveComplete=Unknown (FinishAllowed assumes no further server messages are expected)."
                        )
                for tr in states[pr_state]["transitions"]:
                    if tr["op"] == "Read" and tr.get("outcome") == "ok" and tr["target"] == q:
                        tr["target"] = pr_state
                    elif tr["op"] == "Finish":
                        tr["advisory"] = (
                            f"CONDITIONAL_VERIFICATION: Finish() called in state '{q}' with "
                            f"ReceiveComplete=No (FinishAllowed assumes no further server messages are expected)."
                        )

        for q, d in list(states.items()):
            if q in (NULL_STATE, ABORT_STATE, DONE_STATE, CLEANUP_STATE):
                continue
            trs = d["transitions"]
            has_write = any(t["op"] == "Write" for t in trs)
            has_wd = any(t["op"] == "WritesDone" for t in trs)
            has_read_ok = any(t["op"] == "Read" and t.get("outcome", "ok") == "ok" for t in trs)
            has_read_eos = any(t["op"] == "Read" and t.get("outcome") == "eos" for t in trs)

            if has_write:
                _add_tr(d, "Write", "fail", ABORT_STATE)
                for wt in [t for t in trs if t["op"] == "Write"]:
                    tgt_trs = states.get(wt["target"], {}).get("transitions", [])
                    if has_wd or any(t["op"] == "WritesDone" for t in tgt_trs):
                        _add_tr(d, "WriteLast", "ok", wt["target"], guard=wt.get("guard"))
                        _add_tr(d, "WriteLast", "fail", ABORT_STATE)
            if has_wd:
                _add_tr(d, "WritesDone", "fail", ABORT_STATE)
                _add_tr(d, "WriteLast", "fail", ABORT_STATE)
            if has_read_ok and not has_read_eos:
                _add_tr(d, "Read", "eos", CLEANUP_STATE)
            if d["terminal"]:
                _add_tr(d, "Reset", "ok", NULL_STATE)
            else:
                _add_tr(d, "TryCancel", "ok", CLEANUP_STATE)

    else:
        _add_tr(states[ABORT_STATE], "ServerReturn", "OK", DONE_STATE)
        _add_tr(states[ABORT_STATE], "Reset", "ok", NULL_STATE)
        _add_tr(states[DONE_STATE], "Reset", "ok", NULL_STATE)

        # Identify states entered via Read(eos)
        eos_entry_targets: Set[str] = set()
        for q, d in states.items():
            for tr in d["transitions"]:
                if tr["op"] == "Read" and tr.get("outcome") == "eos":
                    eos_entry_targets.add(tr["target"])

        # Add server WriteLast -> write-closed twin states and fail -> ABORT
        base_keys = [
            k for k in list(states.keys())
            if k not in (NULL_STATE, ABORT_STATE, DONE_STATE)
        ]
        for q in base_keys:
            d = states[q]
            write_trs = [t for t in d["transitions"] if t["op"] == "Write"]
            if write_trs and not d["terminal"]:
                wc = f"{q}__WCLOSED"
                states[wc] = {
                    "description": f"{q} write-closed after WriteLast",
                    "terminal": False,
                    "transitions": [dict(t) for t in d["transitions"] if t["op"] != "Write"],
                }
                if q in eos_entry_targets:
                    eos_entry_targets.add(wc)
                for wt in write_trs:
                    _add_tr(d, "WriteLast", "ok", wc, guard=wt.get("guard"))
                _add_tr(d, "WriteLast", "fail", ABORT_STATE)
                _add_tr(d, "Write", "fail", ABORT_STATE)

        # Fallback Read(eos) for single-read states without explicit Read(eos) edge
        for q in list(base_keys):
            d = states[q]
            trs = d["transitions"]
            has_read_ok = any(t["op"] == "Read" and t.get("outcome", "ok") == "ok" for t in trs)
            has_read_eos = any(t["op"] == "Read" and t.get("outcome") == "eos" for t in trs)
            if has_read_ok and not has_read_eos:
                amb = f"{q}__EOS_AMBIG"
                states[amb] = {
                    "description": f"{q} after unexpected Read(eos)",
                    "terminal": d["terminal"],
                    "transitions": [dict(t) for t in d["transitions"]],
                }
                _add_tr(d, "Read", "eos", amb)
                eos_entry_targets.add(amb)

        # Add ServerCancelled (IsCancelled) transitions on all non-null/non-done states
        for q in list(states.keys()):
            if q in (NULL_STATE, DONE_STATE):
                continue
            d = states[q]
            if q == ABORT_STATE:
                eos_modes[q] = "confirmed_cancel"
                continue
            if q in eos_entry_targets:
                eos_modes[q] = "ambiguous"
                norm = f"{q}__EOS_NORM"
                states[norm] = {
                    "description": f"{q} confirmed normal EOS",
                    "terminal": d["terminal"],
                    "transitions": [dict(t) for t in d["transitions"]],
                }
                eos_modes[norm] = "confirmed_norm"
                _add_tr(d, "ServerCancelled", "true", ABORT_STATE)
                _add_tr(d, "ServerCancelled", "false", norm)
                _add_tr(states[norm], "ServerCancelled", "true", ABORT_STATE)
                _add_tr(states[norm], "ServerCancelled", "false", norm)
            else:
                _add_tr(d, "ServerCancelled", "true", q)
                _add_tr(d, "ServerCancelled", "false", q)
            if d["terminal"]:
                _add_tr(d, "Reset", "ok", NULL_STATE)

    term_states = {name for name, data in states.items() if data.get("terminal", False)}
    return states, term_states, eos_modes


# ============================================================================
# Clang AST Inspection Utilities
# ============================================================================

def find_decl_ref_name(node: dict) -> Optional[str]:
    """Recursively searches for a variable, parameter, or `this->field` reference."""
    if not isinstance(node, dict):
        return None
    kind = node.get("kind")
    if kind == "DeclRefExpr":
        ref = node.get("referencedDecl", {})
        ref_kind = ref.get("kind", "")
        ref_name = ref.get("name") or node.get("name")
        if ref_kind in ("VarDecl", "ParmVarDecl") and ref_name:
            return ref_name
    elif kind == "MemberExpr":
        qtype = node.get("type", {}).get("qualType", "")
        name = node.get("name")
        if name and qtype != "<bound member function type>":
            inner = node.get("inner", [])
            if inner and inner[0].get("kind") == "CXXThisExpr":
                return name
    for child in node.get("inner", []):
        res = find_decl_ref_name(child)
        if res:
            return res
    return None


def has_member_call(node: dict, target_member: str) -> bool:
    if not isinstance(node, dict):
        return False
    if node.get("kind") == "CXXMemberCallExpr":
        inner = node.get("inner", [])
        if inner and inner[0].get("kind") == "MemberExpr" and inner[0].get("name") == target_member:
            return True
    return any(has_member_call(ch, target_member) for ch in node.get("inner", []))


def has_any_call(node: dict) -> bool:
    if not isinstance(node, dict):
        return False
    if node.get("kind") in ("CXXMemberCallExpr", "CallExpr", "CXXConstructExpr", "CXXThrowExpr"):
        return True
    return any(has_any_call(ch) for ch in node.get("inner", []))


def find_member_call(node: dict, target_members: Tuple[str, ...]) -> Optional[Tuple[Optional[str], str]]:
    if not isinstance(node, dict):
        return None
    if node.get("kind") == "CXXMemberCallExpr":
        inner = node.get("inner", [])
        if inner and inner[0].get("kind") == "MemberExpr":
            mname = inner[0].get("name", "")
            if mname in target_members:
                return (find_decl_ref_name(inner[0]), mname)
    for ch in node.get("inner", []):
        hit = find_member_call(ch, target_members)
        if hit is not None:
            return hit
    return None


def find_member_call_node(node: dict, target_members: Tuple[str, ...]) -> Optional[dict]:
    if not isinstance(node, dict):
        return None
    if node.get("kind") == "CXXMemberCallExpr":
        inner = node.get("inner", [])
        if inner and inner[0].get("kind") == "MemberExpr" and inner[0].get("name", "") in target_members:
            return node
    for ch in node.get("inner", []):
        hit = find_member_call_node(ch, target_members)
        if hit is not None:
            return hit
    return None


def _unwrap_cast_paren(node: Optional[dict]) -> dict:
    cur = node if isinstance(node, dict) else {}
    while isinstance(cur, dict) and cur.get("kind") in ("ImplicitCastExpr", "ParenExpr", "ExprWithCleanups"):
        inner = cur.get("inner", [])
        if not inner:
            break
        cur = inner[0]
    return cur if isinstance(cur, dict) else {}


def is_false_literal_expr(node: Optional[dict]) -> bool:
    if not node:
        return True
    kind = node.get("kind", "")
    if kind == "CXXBoolLiteralExpr" and node.get("value") is False:
        return True
    if kind == "IntegerLiteral" and str(node.get("value", "")) == "0":
        return True
    if kind in ("ImplicitCastExpr", "ParenExpr"):
        return any(is_false_literal_expr(ch) for ch in node.get("inner", []))
    return False


def _has_nullptr_literal(node: Optional[dict]) -> bool:
    if not isinstance(node, dict):
        return False
    if node.get("kind") == "CXXNullPtrLiteralExpr":
        return True
    return any(_has_nullptr_literal(ch) for ch in node.get("inner", []))


def _has_false_comparison(node: dict) -> Optional[dict]:
    unwrapped = _unwrap_cast_paren(node)
    if unwrapped.get("kind") == "BinaryOperator" and unwrapped.get("opcode") == "==":
        ch = unwrapped.get("inner", [])
        if len(ch) == 2:
            if is_false_literal_expr(ch[1]):
                return ch[0]
            if is_false_literal_expr(ch[0]):
                return ch[1]
    return None


def is_negated_expr(node: dict) -> bool:
    unwrapped = _unwrap_cast_paren(node)
    if unwrapped.get("kind") == "UnaryOperator" and unwrapped.get("opcode") == "!":
        return True
    if _has_false_comparison(unwrapped) is not None:
        return True
    if unwrapped.get("kind") == "BinaryOperator" and unwrapped.get("opcode") == "&&":
        return any(is_negated_expr(ch) for ch in unwrapped.get("inner", []))
    return False


def _extract_negated_target(cond: dict) -> Optional[dict]:
    unwrapped = _unwrap_cast_paren(cond)
    if unwrapped.get("kind") == "UnaryOperator" and unwrapped.get("opcode") == "!":
        inner = unwrapped.get("inner", [])
        return inner[0] if inner else None
    cmp_inner = _has_false_comparison(unwrapped)
    if cmp_inner is not None:
        return cmp_inner
    return None


def _extract_pure_predicate_key(node: Optional[dict]) -> Optional[Tuple[str, bool]]:
    """Extracts `(key, is_negated)` for a pure scalar bool ref or 0-arg member predicate."""
    if not isinstance(node, dict):
        return None
    unwrapped = _unwrap_cast_paren(node)
    negated = False
    if unwrapped.get("kind") == "UnaryOperator" and unwrapped.get("opcode") == "!":
        inner = unwrapped.get("inner", [])
        if not inner:
            return None
        negated = True
        core = _unwrap_cast_paren(inner[0])
    else:
        cmp_inner = _has_false_comparison(unwrapped)
        if cmp_inner is not None:
            negated = True
            core = _unwrap_cast_paren(cmp_inner)
        else:
            core = unwrapped

    kind = core.get("kind", "")
    if kind == "CXXMemberCallExpr":
        inner = core.get("inner", [])
        if len(inner) == 1 and inner[0].get("kind") == "MemberExpr":
            mname = inner[0].get("name", "")
            excluded = ("Read", "Write", "WriteLast", "WritesDone", "Finish", "TryCancel", "reset", "IsCancelled")
            if mname and mname not in excluded:
                recv = find_decl_ref_name(inner[0]) or ""
                return (f"pred:{recv}.{mname}", negated)
        return None
    if kind == "DeclRefExpr" and not has_any_call(core):
        vname = find_decl_ref_name(core)
        return (vname, negated) if vname else None
    return None


def _is_stream_qualtype(qtype: str) -> bool:
    return any(
        tok in qtype
        for tok in (
            "ClientReader", "ClientWriter", "ClientReaderWriter",
            "ReaderInterface", "WriterInterface", "ReaderWriterInterface",
            "ServerReader", "ServerWriter", "ServerReaderWriter",
        )
    )


def _is_bool_qualtype(qtype: str) -> bool:
    toks = qtype.replace("&", " ").replace("*", " ").split()
    return "_Bool" in toks or "bool" in toks


_NON_OK_STATUS_NAMES = frozenset({
    "CANCELLED", "UNKNOWN", "INVALID_ARGUMENT", "DEADLINE_EXCEEDED",
    "NOT_FOUND", "ALREADY_EXISTS", "PERMISSION_DENIED", "RESOURCE_EXHAUSTED",
    "FAILED_PRECONDITION", "ABORTED", "OUT_OF_RANGE", "UNIMPLEMENTED",
    "INTERNAL", "UNAVAILABLE", "DATA_LOSS", "UNAUTHENTICATED",
})


def _is_status_qualtype(qtype: str) -> bool:
    return "Status" in qtype and "StatusCode" not in qtype


def _classify_status_expr(node: Optional[dict], scalar_vars: Dict[str, str]) -> str:
    if not isinstance(node, dict):
        return "Unknown"
    kind = node.get("kind", "")

    if kind in (
        "ReturnStmt", "ExprWithCleanups", "ImplicitCastExpr", "ParenExpr",
        "MaterializeTemporaryExpr", "CXXBindTemporaryExpr", "CXXFunctionalCastExpr",
    ):
        inner = node.get("inner", [])
        if len(inner) == 1:
            return _classify_status_expr(inner[0], scalar_vars)
        if not inner:
            return "Unknown"
        sub_vals = [_classify_status_expr(ch, scalar_vars) for ch in inner]
        return sub_vals[0] if len(set(sub_vals)) == 1 else "Unknown"

    if kind == "DeclRefExpr":
        ref = node.get("referencedDecl", {})
        name = ref.get("name") or node.get("name", "")
        qt = node.get("type", {}).get("qualType", "")
        ref_kind = ref.get("kind", "")
        if name == "OK" and ("Status" in qt or "StatusCode" in qt or ref_kind in ("EnumConstantDecl", "VarDecl")):
            return "OK"
        if ref_kind == "EnumConstantDecl" and "StatusCode" in qt and name != "OK":
            return "non_ok"
        if name in _NON_OK_STATUS_NAMES and ("Status" in qt or "StatusCode" in qt):
            return "non_ok"
        v = scalar_vars.get(name)
        if v in ("OK", "non_ok", "Unknown"):
            return v
        return "Unknown"

    if kind == "MemberExpr":
        mname = node.get("name", "")
        qt = node.get("type", {}).get("qualType", "")
        if mname == "OK" and ("Status" in qt or not qt):
            return "OK"
        if mname in _NON_OK_STATUS_NAMES and ("Status" in qt or not qt):
            return "non_ok"
        return "Unknown"

    if kind in ("CXXConstructExpr", "CXXTemporaryObjectExpr"):
        qt = node.get("type", {}).get("qualType", "")
        ch = node.get("inner", [])
        if "Status" in qt or not qt:
            return "OK" if not ch else _classify_status_expr(ch[0], scalar_vars)
        return "Unknown"

    if kind in ("CallExpr", "CXXMemberCallExpr"):
        inner = node.get("inner", [])
        if inner:
            callee = inner[0]
            ckind = callee.get("kind", "")
            cname = callee.get("name") or callee.get("referencedDecl", {}).get("name", "")
            cqt = callee.get("type", {}).get("qualType", "")
            if ckind in ("DeclRefExpr", "MemberExpr") and ("Status" in cqt or not cqt):
                if cname == "OK":
                    return "OK"
                if cname in _NON_OK_STATUS_NAMES:
                    return "non_ok"
        return "Unknown"

    if kind == "ConditionalOperator":
        ch = node.get("inner", [])
        if len(ch) == 3:
            t_res = _classify_status_expr(ch[1], scalar_vars)
            f_res = _classify_status_expr(ch[2], scalar_vars)
            return t_res if t_res == f_res else "Unknown"
        return "Unknown"

    inner = node.get("inner", [])
    if len(inner) == 1:
        return _classify_status_expr(inner[0], scalar_vars)
    return "Unknown"


def decode_clang_json_stream(s: str) -> List[dict]:
    decoder = json.JSONDecoder()
    idx = 0
    decls = []
    while idx < len(s):
        s_slice = s[idx:].lstrip()
        if not s_slice:
            break
        idx = len(s) - len(s_slice)
        try:
            obj, end_idx = decoder.raw_decode(s, idx)
            decls.append(obj)
            idx = end_idx
        except Exception:
            idx += 1
    return decls


def find_all_methods(nodes: List[dict], results: Optional[List[dict]] = None) -> List[dict]:
    if results is None:
        results = []
    for n in nodes:
        if not isinstance(n, dict):
            continue
        kind = n.get("kind", "")
        if kind in ("FunctionDecl", "CXXMethodDecl", "CXXDestructorDecl", "CXXConstructorDecl"):
            if any(ch.get("kind") == "CompoundStmt" for ch in n.get("inner", [])):
                results.append(n)
        if "inner" in n and kind in ("TranslationUnitDecl", "NamespaceDecl", "CXXRecordDecl", "LinkageSpecDecl"):
            find_all_methods(n["inner"], results)
    return results


# ============================================================================
# Core 3-Tuple Static Typestate Checker
# ============================================================================

class ClangSessionChecker:
    """Path-sensitive 3-tuple AST verifier backed by a totalized lifecycle DFSM."""

    MAX_LOOP_STATES = 64
    STREAM_IO_OPS = ("Write", "WriteLast", "WritesDone", "Read", "Finish")

    def __init__(self, spec_path: Optional[Path] = None, spec_dict: Optional[dict] = None):
        if spec_dict is not None:
            self.spec = spec_dict
        elif spec_path is not None:
            with open(spec_path, "r", encoding="utf-8") as f:
                self.spec = json.load(f)
        else:
            raise ValueError("Either spec_path or spec_dict must be provided")

        self.protocol = self.spec["protocol"]
        self.method_names = set(self.protocol.get("method_aliases", [self.protocol["method"]]))
        self.method_names.add(self.protocol["method"])
        self.states = self.spec["states"]
        self.initial_state = self.spec["initial_state"]
        self.terminal_states = {name for name, data in self.states.items() if data.get("terminal", False)}
        self.is_default_level1: bool = bool(self.protocol.get("is_default_level1", False))

        self.dfsm_states, self.dfsm_terminal_states, self.state_eos_modes = complete_lifecycle_dfsm(
            self.states, self.protocol, self.initial_state
        )

        self.payload_groups: Dict[str, Tuple[str, int]] = {}
        raw_groups = self.spec.get("payload_groups") or {}
        if raw_groups:
            for setter, info in raw_groups.items():
                self.payload_groups[setter] = (info["group"], int(info["case"]))
        elif "payload_setters" in self.spec:
            default_grp = self._infer_default_group()
            for setter, val in self.spec["payload_setters"].items():
                self.payload_groups[setter] = (default_grp, int(val))
        else:
            for sdata in self.states.values():
                for tr in sdata.get("transitions", []):
                    self._register_guard_setters(tr.get("guard"))

        self.payload_setters: Dict[str, int] = {k: v[1] for k, v in self.payload_groups.items()}
        self._group_names: Set[str] = {grp for grp, _ in self.payload_groups.values()}
        for sdata in self.states.values():
            for tr in sdata.get("transitions", []):
                g = tr.get("guard") or {}
                if g.get("field"):
                    self._group_names.add(g["field"])

        self.diagnostics: List[Tuple[str, str]] = []
        self._emitted_keys: Set[Tuple[int, str]] = set()
        self.incomplete_loops: int = 0
        self.max_loop_configs_explored: int = 0
        self.observed_server_eos_modes: Set[str] = set()
        self.conditional_verifications: int = 0
        self.unknown_status_returns: int = 0
        self.server_app_err_returns: int = 0

    def _reset_run_metrics(self):
        self.diagnostics = []
        self._emitted_keys = set()
        self.incomplete_loops = 0
        self.max_loop_configs_explored = 0
        self.observed_server_eos_modes = set()
        self.conditional_verifications = 0
        self.unknown_status_returns = 0
        self.server_app_err_returns = 0

    def _infer_default_group(self) -> str:
        for sdata in self.states.values():
            for tr in sdata.get("transitions", []):
                g = tr.get("guard") or {}
                if g.get("field"):
                    return g["field"]
                for cl in g.get("clauses", []):
                    if cl.get("field"):
                        return cl["field"]
        return "payload"

    def _register_guard_setters(self, guard: Optional[dict]):
        if not guard:
            return
        if guard.get("type") == "all":
            for cl in guard.get("clauses", []):
                self._register_guard_setters(cl)
            return
        if guard.get("type") == "oneof_case" and guard.get("case_name") and guard.get("expected_case") is not None:
            grp = guard.get("field") or "payload"
            self.payload_groups[guard["case_name"]] = (grp, int(guard["expected_case"]))

    @classmethod
    def from_default_level1(cls, rpc_type: str, method_name: str, role: str = "client") -> "ClangSessionChecker":
        """Constructs the universal Level-1 gRPC Stream Automaton matching gRPC 1.72.0 sync_stream.h."""
        if role == "server":
            if rpc_type == "SERVER_STREAMING":
                spec = {
                    "schema_version": "grpc.session.v1",
                    "protocol": {"method": method_name, "rpc_type": "SERVER_STREAMING", "role": "server", "is_default_level1": True},
                    "payload_setters": {},
                    "initial_state": "S0_WRITING",
                    "states": {
                        "S0_WRITING": {
                            "terminal": False,
                            "transitions": [
                                {"op": "Write", "outcome": "ok", "target": "S0_WRITING", "guard": None},
                                {"op": "ServerReturn", "outcome": "OK", "target": "S1_FINISHED", "guard": None},
                            ],
                        },
                        "S1_FINISHED": {"terminal": True, "transitions": []},
                    },
                }
            elif rpc_type == "CLIENT_STREAMING":
                spec = {
                    "schema_version": "grpc.session.v1",
                    "protocol": {"method": method_name, "rpc_type": "CLIENT_STREAMING", "role": "server", "is_default_level1": True},
                    "payload_setters": {},
                    "initial_state": "S0_READING",
                    "states": {
                        "S0_READING": {
                            "terminal": False,
                            "transitions": [
                                {"op": "Read", "outcome": "ok", "target": "S0_READING", "guard": None},
                                {"op": "Read", "outcome": "eos", "target": "S1_INPUT_CLOSED", "guard": None},
                                {"op": "ServerReturn", "outcome": "OK", "target": "S2_FINISHED", "guard": None},
                            ],
                        },
                        "S1_INPUT_CLOSED": {
                            "terminal": False,
                            "transitions": [
                                {"op": "ServerReturn", "outcome": "OK", "target": "S2_FINISHED", "guard": None},
                            ],
                        },
                        "S2_FINISHED": {"terminal": True, "transitions": []},
                    },
                }
            else:
                spec = {
                    "schema_version": "grpc.session.v1",
                    "protocol": {"method": method_name, "rpc_type": "BIDIRECTIONAL_STREAMING", "role": "server", "is_default_level1": True},
                    "payload_setters": {},
                    "initial_state": "S0_OPEN",
                    "states": {
                        "S0_OPEN": {
                            "terminal": False,
                            "transitions": [
                                {"op": "Read", "outcome": "ok", "target": "S0_OPEN", "guard": None},
                                {"op": "Write", "outcome": "ok", "target": "S0_OPEN", "guard": None},
                                {"op": "Read", "outcome": "eos", "target": "S1_INPUT_CLOSED", "guard": None},
                                {"op": "ServerReturn", "outcome": "OK", "target": "S2_FINISHED", "guard": None},
                            ],
                        },
                        "S1_INPUT_CLOSED": {
                            "terminal": False,
                            "transitions": [
                                {"op": "Write", "outcome": "ok", "target": "S1_INPUT_CLOSED", "guard": None},
                                {"op": "ServerReturn", "outcome": "OK", "target": "S2_FINISHED", "guard": None},
                            ],
                        },
                        "S2_FINISHED": {"terminal": True, "transitions": []},
                    },
                }
            return cls(spec_dict=spec)

        if rpc_type == "SERVER_STREAMING":
            spec = {
                "schema_version": "grpc.session.v1",
                "protocol": {"method": method_name, "rpc_type": "SERVER_STREAMING", "role": "client", "is_default_level1": True},
                "payload_setters": {},
                "initial_state": "S0_READING",
                "states": {
                    "S0_READING": {
                        "terminal": False,
                        "transitions": [
                            {"op": "Read", "outcome": "ok", "target": "S0_READING", "guard": None},
                            {"op": "Read", "outcome": "eos", "target": "S1_EOS_AWAIT_FINISH", "guard": None},
                            {"op": "Finish", "outcome": "OK", "target": "S2_FINISHED", "guard": None},
                        ],
                    },
                    "S1_EOS_AWAIT_FINISH": {
                        "terminal": False,
                        "transitions": [
                            {"op": "Finish", "outcome": "OK", "target": "S2_FINISHED", "guard": None},
                        ],
                    },
                    "S2_FINISHED": {"terminal": True, "transitions": []},
                },
            }
        elif rpc_type == "CLIENT_STREAMING":
            spec = {
                "schema_version": "grpc.session.v1",
                "protocol": {"method": method_name, "rpc_type": "CLIENT_STREAMING", "role": "client", "is_default_level1": True},
                "payload_setters": {},
                "initial_state": "S0_WRITING",
                "states": {
                    "S0_WRITING": {
                        "terminal": False,
                        "transitions": [
                            {"op": "Write", "outcome": "ok", "target": "S0_WRITING", "guard": None},
                            {"op": "WritesDone", "outcome": "ok", "target": "S1_HALF_CLOSED", "guard": None},
                            {"op": "Finish", "outcome": "OK", "target": "S2_FINISHED", "guard": None},
                        ],
                    },
                    "S1_HALF_CLOSED": {
                        "terminal": False,
                        "transitions": [
                            {"op": "Finish", "outcome": "OK", "target": "S2_FINISHED", "guard": None},
                        ],
                    },
                    "S2_FINISHED": {"terminal": True, "transitions": []},
                },
            }
        else:
            spec = {
                "schema_version": "grpc.session.v1",
                "protocol": {"method": method_name, "rpc_type": "BIDIRECTIONAL_STREAMING", "role": "client", "is_default_level1": True},
                "payload_setters": {},
                "initial_state": "S0_OPEN",
                "states": {
                    "S0_OPEN": {
                        "terminal": False,
                        "transitions": [
                            {"op": "Write", "outcome": "ok", "target": "S0_OPEN", "guard": None},
                            {"op": "Read", "outcome": "ok", "target": "S0_OPEN", "guard": None},
                            {"op": "WritesDone", "outcome": "ok", "target": "S1_WRITE_CLOSED", "guard": None},
                            {"op": "Read", "outcome": "eos", "target": "S2_RESPONSE_EOS", "guard": None},
                            {"op": "Finish", "outcome": "OK", "target": "S3_FINISHED", "guard": None},
                        ],
                    },
                    "S1_WRITE_CLOSED": {
                        "terminal": False,
                        "transitions": [
                            {"op": "Read", "outcome": "ok", "target": "S1_WRITE_CLOSED", "guard": None},
                            {"op": "Read", "outcome": "eos", "target": "S2_RESPONSE_EOS", "guard": None},
                            {"op": "Finish", "outcome": "OK", "target": "S3_FINISHED", "guard": None},
                        ],
                    },
                    "S2_RESPONSE_EOS": {
                        "terminal": False,
                        "transitions": [
                            {"op": "Finish", "outcome": "OK", "target": "S3_FINISHED", "guard": None},
                        ],
                    },
                    "S3_FINISHED": {"terminal": True, "transitions": []},
                },
            }
        return cls(spec_dict=spec)

    def emit_diagnostic(self, file_path: str, line: int, col: int, severity: str, message: str):
        key = (line, message)
        if key in self._emitted_keys:
            return
        self._emitted_keys.add(key)

        diag = f"{file_path}:{line}:{col}: {severity}: [grpc-session] {message}"
        self.diagnostics.append((severity, diag))
        if severity == "error":
            print(f"\033[1;31m{diag}\033[0m")
        elif severity == "warning":
            print(f"\033[1;33m{diag}\033[0m")
        else:
            print(f"\033[1;32m{diag}\033[0m")

    def run_clang_ast_dump(self, cpp_file: Path, ast_filter: str = "Run",
                           extra_flags: Optional[List[str]] = None) -> List[dict]:
        clang_cmd = [
            "clang++",
            "--target=x86_64-w64-windows-gnu",
            "--sysroot=C:/msys64/ucrt64",
            "-DPROTOBUF_USE_DLLS",
            "-I", str(cpp_file.parent),
            "-I", str(cpp_file.parent.parent),
            "-I", r"C:\msys64\ucrt64\include",
        ]
        clang_cmd.extend(extra_flags if extra_flags else ["-std=c++17"])
        clang_cmd.extend([
            "-Xclang", f"-ast-dump-filter={ast_filter}",
            "-Xclang", "-ast-dump=json",
            "-fsyntax-only",
            str(cpp_file),
        ])
        res = subprocess.run(clang_cmd, capture_output=True, text=True, encoding="utf-8", errors="replace")
        if res.returncode != 0 and not res.stdout:
            raise RuntimeError(f"Clang AST dump failed:\n{res.stderr}")
        return decode_clang_json_stream(res.stdout)

    def analyze_file(self, cpp_file: Path, extra_flags: Optional[List[str]] = None) -> bool:
        self._reset_run_metrics()
        role = self.protocol.get("role", "client")
        svc_name = self.protocol.get("service", "gRPC")
        print(f"\n[*] Analyzing C++ source: {cpp_file.name}")
        print(f"[*] Target gRPC Service: {svc_name}.{self.protocol['method']} (role={role})")

        decls = self.run_clang_ast_dump(cpp_file, extra_flags=extra_flags)
        target_funcs = []
        for d in find_all_methods(decls):
            file_included = d.get("loc", {}).get("file")
            if file_included and not file_included.endswith(cpp_file.name):
                continue
            if role == "server":
                if any(
                    ch.get("kind") == "ParmVarDecl"
                    and any(st in ch.get("type", {}).get("qualType", "")
                            for st in ("ServerReader", "ServerWriter", "ServerReaderWriter"))
                    for ch in d.get("inner", [])
                ):
                    target_funcs.append(d)
            else:
                if any(has_member_call(d, m) for m in self.method_names):
                    target_funcs.append(d)

        if not target_funcs:
            print(f"[-] No target analysis function found in {cpp_file.name}")
            return False

        for func in target_funcs:
            self._analyze_function(func, cpp_file)

        errors = [d for sev, d in self.diagnostics if sev == "error"]
        if not errors:
            print(f"\033[1;32m[+] PASSED: All protocol invariants statically verified for {cpp_file.name}\033[0m")
            return True
        print(f"\033[1;31m[-] FAILED: Detected {len(errors)} protocol violation(s) in {cpp_file.name}\033[0m")
        return False

    def analyze_real_methods(self, cpp_file: Path, methods: List[dict],
                             initial_stream_state: Optional[str] = None) -> bool:
        self._reset_run_metrics()
        frontier = [AbstractState()]
        if initial_stream_state:
            frontier[0].stream_states["stream"] = initial_stream_state

        for idx, func in enumerate(methods):
            is_last = (idx == len(methods) - 1)
            frontier = self._analyze_function(
                func, cpp_file,
                shared_frontier=frontier,
                check_end_of_func=is_last,
            )

        errors = [d for sev, d in self.diagnostics if sev == "error"]
        return len(errors) == 0

    def _collect_typed_stream_vars(self, node: dict, out: Optional[Set[str]] = None) -> Set[str]:
        if out is None:
            out = set()
        if not isinstance(node, dict):
            return out
        kind = node.get("kind", "")
        if kind in ("VarDecl", "ParmVarDecl", "MemberExpr"):
            qt = node.get("type", {}).get("qualType", "")
            name = node.get("name")
            if name and _is_stream_qualtype(qt):
                out.add(name)
        for ch in node.get("inner", []):
            self._collect_typed_stream_vars(ch, out)
        return out

    def _analyze_function(self, func: dict, cpp_file: Path,
                          shared_frontier: Optional[List[AbstractState]] = None,
                          check_end_of_func: bool = True) -> List[AbstractState]:
        func_line = func.get("loc", {}).get("line") or self._get_line(func, 1)
        frontier = shared_frontier if shared_frontier is not None else [AbstractState()]
        known_stream_vars = self._collect_typed_stream_vars(func)

        if self.protocol.get("role") == "server":
            server_params = [
                ch.get("name") or "stream"
                for ch in func.get("inner", [])
                if ch.get("kind") == "ParmVarDecl"
                and any(st in ch.get("type", {}).get("qualType", "")
                        for st in ("ServerReader", "ServerWriter", "ServerReaderWriter"))
            ]
            for st in frontier:
                for pname in server_params:
                    st.stream_states.setdefault(pname, self.initial_state)
                if not server_params and not st.stream_states:
                    st.stream_states["stream"] = self.initial_state

        body = next((inn for inn in func.get("inner", []) if inn.get("kind") == "CompoundStmt"), None)
        if not body:
            return frontier

        res = self._walk_stmts(
            body.get("inner", []),
            cpp_file,
            frontier,
            check_return_termination=check_end_of_func,
            in_try_ctx=False,
            known_stream_vars=known_stream_vars,
        )

        if check_end_of_func and not res.terminated:
            self._check_terminal_frontier(res.fallthrough, cpp_file, func_line, "at end of function")

        combined_exits = res.return_exits + ([] if res.terminated else res.fallthrough)
        return dedup_states(combined_exits) if combined_exits else dedup_states(frontier)

    def _check_terminal_frontier(self, frontier: List[AbstractState], cpp_file: Path, line: int,
                                 context_desc: str, custom_msg: Optional[str] = None):
        for st in frontier:
            for stream_var, current_state in list(st.stream_states.items()):
                if current_state not in self.dfsm_terminal_states:
                    col = 1 if context_desc == "at end of function" else 9
                    msg = custom_msg.format(stream_var=stream_var, current_state=current_state) if custom_msg else (
                        f"Stream lifecycle leak (Level 1 termination): Stream '{stream_var}' destroyed {context_desc} "
                        f"in non-terminal state '{current_state}'. Expected terminal state {sorted(self.terminal_states)} "
                        f"(missing WritesDone() and Finish()). Server HTTP/2 resources will leak."
                    )
                    self.emit_diagnostic(cpp_file.name, line, col, "error", msg)

    # ------------------------------------------------------------------------
    # Uniform DFSM Transition Helpers (All Lifecycle Semantics Live in `delta`)
    # ------------------------------------------------------------------------

    def _guard_matches(self, guard: Optional[dict], msg_props: Dict[str, int]) -> bool:
        if not guard:
            return True
        gtype = guard.get("type")
        if gtype == "all":
            return all(self._guard_matches(cl, msg_props) for cl in guard.get("clauses", []))
        if gtype == "oneof_case":
            grp = guard.get("field") or "payload"
            return msg_props.get(grp) == guard.get("expected_case")
        return True

    def _format_expected_guard(self, guard: dict) -> str:
        if guard.get("type") == "all":
            return " and ".join(f"case {c.get('expected_case')} ({c.get('case_name')})" for c in guard.get("clauses", []))
        return f"case {guard.get('expected_case')} ({guard.get('case_name')})"

    def _rebind_stream_var(self, state: AbstractState, stream_var: str):
        if stream_var not in state.stream_states:
            old_key = "stream" if "stream" in state.stream_states else (
                next(iter(state.stream_states.keys())) if len(state.stream_states) == 1 else None
            )
            if old_key is not None:
                state.stream_states[stream_var] = state.stream_states.pop(old_key)

    def _lookup_transitions(self, cur_state: str, op: str, outcome: Optional[str]) -> List[dict]:
        trs = self.dfsm_states.get(cur_state, {}).get("transitions", [])
        matching = [
            t for t in trs
            if t["op"] == op and (outcome is None or t.get("outcome") is None or t.get("outcome") == outcome)
        ]
        if not matching and op == "Finish":
            matching = [t for t in trs if t["op"] == "Finish"]
        return matching

    def _step_op(
        self,
        state: AbstractState,
        stream_var: str,
        op: str,
        outcome: Optional[str],
        args: List[str],
        cpp_file: Path,
        line: int,
        emit_errors: bool = True,
        emit_advisories: bool = True,
    ) -> bool:
        """Executes one DFSM transition on `state` via `self.dfsm_states`. Returns True iff valid."""
        self._rebind_stream_var(state, stream_var)
        cur_state = state.stream_states.get(stream_var, self.initial_state)
        transitions = self.dfsm_states.get(cur_state, {}).get("transitions", [])
        matching = self._lookup_transitions(cur_state, op, outcome)

        if not matching:
            if emit_errors:
                if op in ("Write", "WriteLast"):
                    msg = (
                        f"Protocol violation (Level 1 ordering): Illegal {op}() in state '{cur_state}'. "
                        f"No write transitions permitted (stream is half-closed, response-EOS closed, uninitialized, or finished)."
                    )
                else:
                    msg = (
                        f"Protocol violation (Level 1 sequencing): Illegal {op}() in state '{cur_state}'. "
                        f"Valid operations from this state: {[(t['op'], t.get('outcome')) for t in transitions]}."
                    )
                self.emit_diagnostic(cpp_file.name, line, 9, "error", msg)
            return False

        if op in ("Write", "WriteLast"):
            written_msg_var = args[0] if args else None
            msg_props = state.payload_states.get(written_msg_var, {})
            matched = next((t for t in matching if self._guard_matches(t.get("guard"), msg_props)), None)
            if matched is None:
                if emit_errors:
                    expected_names = [self._format_expected_guard(t["guard"]) for t in matching if t.get("guard")]
                    hints = [t["guard"].get("error_hint") for t in matching if t.get("guard") and t["guard"].get("error_hint")]
                    hint_str = hints[0] if hints else "Payload violates Level 2 contract guard."
                    actual_desc = f"cases {dict(msg_props)}" if msg_props else "unknown/uninitialized case"
                    self.emit_diagnostic(
                        cpp_file.name, line, 9, "error",
                        f"Protocol violation (Level 2 oneof payload progression): In state '{cur_state}', "
                        f"expected {op}() with {', '.join(expected_names)}, but message '{written_msg_var}' has {actual_desc}. "
                        f"{hint_str}",
                    )
                return False
        else:
            matched = matching[0]

        if emit_advisories and matched.get("advisory"):
            self.conditional_verifications += 1
            self.emit_diagnostic(cpp_file.name, line, 9, "warning", matched["advisory"])

        tgt = matched["target"]
        state.stream_states[stream_var] = tgt
        if self.protocol.get("role") == "server" and tgt in self.state_eos_modes:
            self.observed_server_eos_modes.add(self.state_eos_modes[tgt])

        # Client WriteLast / set_last_message composes Write(ok) with immediate WritesDone(ok)
        if op == "WriteLast" and outcome == "ok" and self.protocol.get("role", "client") == "client":
            self._step_op(state, stream_var, "WritesDone", "ok", [], cpp_file, line, emit_errors=emit_errors, emit_advisories=emit_advisories)

        return True

    def _split_observed_io(
        self,
        frontier: List[AbstractState],
        call_node: dict,
        cpp_file: Path,
        line: int,
        bind_bool_var: Optional[str] = None,
    ) -> Tuple[List[AbstractState], List[AbstractState]]:
        """
        Eagerly splits each state in `frontier` into `(ok_states, fail_states)` when a boolean
        return value from Write/WriteLast/WritesDone/Read is observed.
        """
        inner = call_node.get("inner", [])
        m_expr = inner[0] if inner else {}
        mname = m_expr.get("name", "")
        caller = find_decl_ref_name(m_expr) or "stream"
        args = [find_decl_ref_name(arg_node) for arg_node in inner[1:] if find_decl_ref_name(arg_node)]

        op = mname
        if mname in ("Write", "WriteLast"):
            has_last_opt = (
                mname == "WriteLast"
                or any(frontier and (a in frontier[0].scalar_vars and frontier[0].scalar_vars.get(a) == "last_msg") for a in args)
                or any(has_member_call(arg_node, "set_last_message") for arg_node in inner[1:])
            )
            op = "WriteLast" if has_last_opt else "Write"

        fail_outcome = "eos" if op == "Read" else "fail"
        ok_states: List[AbstractState] = []
        fail_states: List[AbstractState] = []

        for st in frontier:
            if mname in ("Write", "WriteLast"):
                has_last_opt = (
                    mname == "WriteLast"
                    or any(st.scalar_vars.get(a) == "last_msg" for a in args)
                    or any(has_member_call(arg_node, "set_last_message") for arg_node in inner[1:])
                )
                eff_op = "WriteLast" if has_last_opt else "Write"
            else:
                eff_op = op

            st_ok = st.clone()
            valid = self._step_op(st_ok, caller, eff_op, "ok", args, cpp_file, line, emit_errors=True)
            if valid:
                if bind_bool_var:
                    st_ok.scalar_vars[bind_bool_var] = "T"
                ok_states.append(st_ok)

                st_fail = st.clone()
                self._rebind_stream_var(st_fail, caller)
                cur_st = st_fail.stream_states.get(caller, self.initial_state)
                if self._lookup_transitions(cur_st, eff_op, fail_outcome):
                    self._step_op(
                        st_fail, caller, eff_op, fail_outcome, [],
                        cpp_file, line, emit_errors=False, emit_advisories=False,
                    )
                if bind_bool_var:
                    st_fail.scalar_vars[bind_bool_var] = "F"
                fail_states.append(st_fail)
            else:
                # Illegal I/O: stay in current state, clear bool provenance (unknown)
                if bind_bool_var:
                    st_ok.scalar_vars.pop(bind_bool_var, None)
                ok_states.append(st_ok)
                fail_states.append(st_ok.clone())

        return dedup_states(ok_states), dedup_states(fail_states)

    # ------------------------------------------------------------------------
    # 5-Channel Control-Flow Transfer
    # ------------------------------------------------------------------------

    def _prune_block_locals(self, stmts: List[dict], result: WalkResult, known_stream_vars: Set[str]):
        """Drops non-stream locals declared inside this block on block exit to keep loop states minimal."""
        local_vars: Set[str] = set()
        for s in stmts:
            if s.get("kind") == "DeclStmt":
                for ch in s.get("inner", []):
                    if ch.get("kind") == "VarDecl":
                        vn = ch.get("name")
                        qt = ch.get("type", {}).get("qualType", "")
                        if vn and vn not in known_stream_vars and not _is_stream_qualtype(qt):
                            local_vars.add(vn)
        if not local_vars:
            return
        for bucket in (result.fallthrough, result.throw_exits, result.break_exits, result.continue_exits):
            for st in bucket:
                for vn in local_vars:
                    st.payload_states.pop(vn, None)
                    st.scalar_vars.pop(vn, None)

    def _walk_stmts(
        self,
        stmts: List[dict],
        cpp_file: Path,
        frontier: List[AbstractState],
        check_return_termination: bool = True,
        in_try_ctx: bool = False,
        known_stream_vars: Optional[Set[str]] = None,
        throw_collect: Optional[List[AbstractState]] = None,
        prune_locals: bool = False,
    ) -> WalkResult:
        cur_frontier = dedup_states(frontier)
        return_exits: List[AbstractState] = []
        throw_exits: List[AbstractState] = []
        break_exits: List[AbstractState] = []
        continue_exits: List[AbstractState] = []

        def finish_res(fallthrough: List[AbstractState]) -> WalkResult:
            wr = WalkResult(fallthrough, return_exits, throw_exits, break_exits, continue_exits)
            if prune_locals and known_stream_vars is not None:
                self._prune_block_locals(stmts, wr, known_stream_vars)
            return wr

        for stmt in stmts:
            if not cur_frontier:
                return finish_res([])

            kind = stmt.get("kind", "")
            line = self._get_line(stmt)

            if kind == "CompoundStmt":
                sub = self._walk_stmts(
                    stmt.get("inner", []), cpp_file, cur_frontier,
                    check_return_termination=check_return_termination,
                    in_try_ctx=in_try_ctx,
                    known_stream_vars=known_stream_vars,
                    throw_collect=throw_collect,
                    prune_locals=True,
                )
                return_exits.extend(sub.return_exits)
                throw_exits.extend(sub.throw_exits)
                break_exits.extend(sub.break_exits)
                continue_exits.extend(sub.continue_exits)
                if sub.terminated:
                    return finish_res([])
                cur_frontier = sub.fallthrough
                continue

            if _unwrap_cast_paren(stmt).get("kind") == "CXXThrowExpr":
                if not in_try_ctx and check_return_termination:
                    self._check_terminal_frontier(
                        cur_frontier, cpp_file, line, "before uncaught throw",
                        custom_msg=(
                            "Stream lifecycle leak (Level 1 exception unwinding): Stream '{stream_var}' destroyed by uncaught throw "
                            f"in non-terminal state '{{current_state}}'. Expected terminal state {sorted(self.terminal_states)} "
                            "(missing Finish()). Server HTTP/2 resources will leak."
                        ),
                    )
                if throw_collect is not None:
                    throw_collect.extend(s.clone() for s in cur_frontier)
                throw_exits.extend(s.clone() for s in cur_frontier)
                return finish_res([])

            if kind == "CXXTryStmt":
                try_body = next((ch for ch in stmt.get("inner", []) if ch.get("kind") == "CompoundStmt"), None)
                catches = [ch for ch in stmt.get("inner", []) if ch.get("kind") == "CXXCatchStmt"]
                entry_states = [s.clone() for s in cur_frontier]
                try_throws: List[AbstractState] = [s.clone() for s in entry_states]
                surviving: List[AbstractState] = []
                if try_body:
                    tb = self._walk_stmts(
                        try_body.get("inner", []), cpp_file, [s.clone() for s in entry_states],
                        check_return_termination=check_return_termination,
                        in_try_ctx=True,
                        known_stream_vars=known_stream_vars,
                        throw_collect=try_throws,
                        prune_locals=True,
                    )
                    return_exits.extend(tb.return_exits)
                    break_exits.extend(tb.break_exits)
                    continue_exits.extend(tb.continue_exits)
                    try_throws.extend(tb.throw_exits)
                    if not tb.terminated:
                        surviving.extend(tb.fallthrough)
                catch_entry = dedup_states(try_throws)
                for c_node in catches:
                    c_body = next((ch for ch in c_node.get("inner", []) if ch.get("kind") == "CompoundStmt"), None)
                    if c_body:
                        cb = self._walk_stmts(
                            c_body.get("inner", []), cpp_file, [s.clone() for s in catch_entry],
                            check_return_termination=check_return_termination,
                            in_try_ctx=in_try_ctx,
                            known_stream_vars=known_stream_vars,
                            throw_collect=throw_collect,
                            prune_locals=True,
                        )
                        return_exits.extend(cb.return_exits)
                        throw_exits.extend(cb.throw_exits)
                        break_exits.extend(cb.break_exits)
                        continue_exits.extend(cb.continue_exits)
                        if not cb.terminated:
                            surviving.extend(cb.fallthrough)
                cur_frontier = dedup_states(surviving)
                if not cur_frontier:
                    return finish_res([])
                continue

            if kind == "DoStmt":
                cur_frontier, d_rets, d_throws = self._handle_do_stmt(
                    stmt, cpp_file, cur_frontier, check_return_termination, in_try_ctx, known_stream_vars, throw_collect
                )
                return_exits.extend(d_rets)
                throw_exits.extend(d_throws)
                continue

            if kind == "DeclStmt":
                if throw_collect is not None and has_any_call(stmt):
                    throw_collect.extend(s.clone() for s in cur_frontier)
                next_frontier: List[AbstractState] = []
                for st in cur_frontier:
                    next_frontier.extend(self._handle_decl_stmt(stmt, st, line, cpp_file, known_stream_vars))
                cur_frontier = dedup_states(next_frontier)
                continue

            if kind == "IfStmt":
                if_res = self._handle_if_stmt(
                    stmt, cpp_file, cur_frontier, check_return_termination, in_try_ctx, known_stream_vars, throw_collect
                )
                return_exits.extend(if_res.return_exits)
                throw_exits.extend(if_res.throw_exits)
                break_exits.extend(if_res.break_exits)
                continue_exits.extend(if_res.continue_exits)
                if if_res.terminated:
                    return finish_res([])
                cur_frontier = if_res.fallthrough
                continue

            if kind == "ReturnStmt":
                ret_frontier: List[AbstractState] = []
                for st in cur_frontier:
                    ret_frontier.extend(self._scan_expr_stmt(stmt, cpp_file, st, line, known_stream_vars))
                ret_frontier = dedup_states(ret_frontier)
                if check_return_termination:
                    if self.protocol.get("role") == "server":
                        for st in ret_frontier:
                            ret_status = _classify_status_expr(stmt, st.scalar_vars)
                            if ret_status == "non_ok":
                                self.server_app_err_returns += 1
                            elif ret_status == "Unknown":
                                self.unknown_status_returns += 1
                                self.emit_diagnostic(
                                    cpp_file.name, line, 9, "warning",
                                    "STATUS_UNKNOWN: Server handler returns unresolved grpc::Status "
                                    "(neither statically known Status::OK nor F_app_err); stream completion "
                                    "cannot be unconditionally classified as NormalCompletion or early error exit.",
                                )
                            else:
                                for svar in list(st.stream_states.keys()):
                                    cur_st = st.stream_states[svar]
                                    if cur_st not in self.dfsm_terminal_states:
                                        self._step_op(st, svar, "ServerReturn", "OK", [], cpp_file, line)
                    else:
                        self._check_terminal_frontier(ret_frontier, cpp_file, line, "on return")
                return_exits.extend(s.clone() for s in ret_frontier)
                return finish_res([])

            if kind == "BreakStmt":
                break_exits.extend(s.clone() for s in cur_frontier)
                return finish_res([])

            if kind == "ContinueStmt":
                continue_exits.extend(s.clone() for s in cur_frontier)
                return finish_res([])

            if kind in ("ForStmt", "WhileStmt", "CXXForRangeStmt"):
                cur_frontier, loop_rets, loop_throws = self._handle_loop_stmt(
                    stmt, kind, cpp_file, cur_frontier, check_return_termination, in_try_ctx, known_stream_vars, throw_collect
                )
                return_exits.extend(loop_rets)
                throw_exits.extend(loop_throws)
                continue

            if throw_collect is not None and has_any_call(stmt):
                throw_collect.extend(s.clone() for s in cur_frontier)

            next_frontier = []
            for st in cur_frontier:
                next_frontier.extend(self._scan_expr_stmt(stmt, cpp_file, st, line, known_stream_vars))
            cur_frontier = dedup_states(next_frontier)

        return finish_res(cur_frontier)

    def _split_condition(
        self,
        cond: dict,
        frontier: List[AbstractState],
        cpp_file: Path,
        line: int,
        known_stream_vars: Optional[Set[str]],
    ) -> Tuple[List[AbstractState], List[AbstractState]]:
        """
        Evaluates an if/while condition once to produce `(then_frontier, else_frontier)`.
        Handles smart-pointer null checks, server IsCancelled(), direct I/O calls,
        boolean variables in `scalar_vars`, and general expressions uniformly.
        """
        is_server = (self.protocol.get("role") == "server")
        neg_target = _extract_negated_target(cond)
        negated = neg_target is not None
        core = neg_target if negated else cond

        # 1. ServerContext::IsCancelled()
        if is_server and has_member_call(cond, "IsCancelled"):
            t_states, e_states = [], []
            for st in frontier:
                st_true = st.clone()
                self._scan_expr_calls(cond, cpp_file, st_true, line, known_stream_vars)
                st_false = st_true.clone()
                for svar in list(st_true.stream_states.keys()):
                    self._step_op(st_true, svar, "ServerCancelled", "true", [], cpp_file, line, emit_errors=False)
                for svar in list(st_false.stream_states.keys()):
                    self._step_op(st_false, svar, "ServerCancelled", "false", [], cpp_file, line, emit_errors=False)
                if is_negated_expr(cond):
                    t_states.append(st_false)
                    e_states.append(st_true)
                else:
                    t_states.append(st_true)
                    e_states.append(st_false)
            return dedup_states(t_states), dedup_states(e_states)

        # 2. Stream smart-pointer / pointer truthiness (`if (stream)` / `if (!stream)`)
        if (
            not has_member_call(cond, "Write")
            and not has_member_call(cond, "Read")
            and not has_member_call(cond, "WritesDone")
            and ("operator bool" in json.dumps(cond) or (
                _unwrap_cast_paren(core).get("kind") == "DeclRefExpr"
                and _is_stream_qualtype(_unwrap_cast_paren(core).get("type", {}).get("qualType", ""))
            ))
        ):
            cvar = find_decl_ref_name(core)
            non_null = [st.clone() for st in frontier if not (cvar and st.stream_states.get(cvar) == NULL_STATE)]
            is_null = [st.clone() for st in frontier if (cvar and st.stream_states.get(cvar) == NULL_STATE)]
            return (is_null, non_null) if negated else (non_null, is_null)

        # 3. Direct stream I/O call inside condition (`Write`, `WriteLast`, `WritesDone`, `Read`)
        io_node = find_member_call_node(cond, ("Write", "WriteLast", "WritesDone", "Read"))
        if io_node is not None:
            ok_states, fail_states = self._split_observed_io(frontier, io_node, cpp_file, line)
            # In `A && stream->Read(...)`, short-circuiting A skips Read() on the false branch
            unwrapped = _unwrap_cast_paren(cond)
            is_and_rhs = (
                not negated
                and unwrapped.get("kind") == "BinaryOperator"
                and unwrapped.get("opcode") == "&&"
                and len(unwrapped.get("inner", [])) == 2
                and find_member_call_node(unwrapped["inner"][1], ("Write", "WriteLast", "WritesDone", "Read")) is not None
                and find_member_call_node(unwrapped["inner"][0], ("Write", "WriteLast", "WritesDone", "Read")) is None
            )
            if negated:
                return fail_states, ok_states
            if is_and_rhs:
                pred_info = _extract_pure_predicate_key(unwrapped["inner"][0])
                skipped = []
                for st in frontier:
                    sc = st.clone()
                    self._scan_expr_calls(unwrapped["inner"][0], cpp_file, sc, line, known_stream_vars)
                    if pred_info is not None:
                        pkey, pneg = pred_info
                        sc.scalar_vars[pkey] = "T" if pneg else "F"
                    skipped.append(sc)
                if pred_info is not None:
                    pkey, pneg = pred_info
                    true_val = "F" if pneg else "T"
                    for st in ok_states:
                        st.scalar_vars[pkey] = true_val
                    for st in fail_states:
                        st.scalar_vars[pkey] = true_val
                return ok_states, dedup_states(fail_states + skipped)
            return ok_states, fail_states

        # 4. Scalar boolean variable or correlated pure predicate condition
        pred_info = _extract_pure_predicate_key(cond)
        if pred_info is not None:
            pkey, pneg = pred_info
            is_correlated_pred = pkey.startswith("pred:") and any(pkey in st.scalar_vars for st in frontier)
            is_plain_var = (not pkey.startswith("pred:")) and _unwrap_cast_paren(core).get("kind") == "DeclRefExpr" and not has_any_call(cond)
            if is_correlated_pred or is_plain_var:
                t_states, f_states = [], []
                for st in frontier:
                    val = st.scalar_vars.get(pkey)
                    if val != "F":
                        st_t = st.clone()
                        if val is not None:
                            st_t.scalar_vars[pkey] = "T"
                        t_states.append(st_t)
                    if val != "T":
                        st_f = st.clone()
                        if val is not None:
                            st_f.scalar_vars[pkey] = "F"
                        f_states.append(st_f)
                return (dedup_states(f_states), dedup_states(t_states)) if pneg else (dedup_states(t_states), dedup_states(f_states))

        # 5. General expression condition
        after = []
        for st in frontier:
            st_c = st.clone()
            self._scan_expr_calls(cond, cpp_file, st_c, line, known_stream_vars)
            after.append(st_c)
        after = dedup_states(after)
        return after, [s.clone() for s in after]

    def _handle_if_stmt(
        self,
        if_stmt: dict,
        cpp_file: Path,
        frontier: List[AbstractState],
        check_return_termination: bool,
        in_try_ctx: bool,
        known_stream_vars: Optional[Set[str]] = None,
        throw_collect: Optional[List[AbstractState]] = None,
    ) -> WalkResult:
        children = if_stmt.get("inner", [])
        if not children:
            return WalkResult(frontier)
        cond = children[0]
        then_node = children[1] if len(children) > 1 else None
        else_node = children[2] if len(children) > 2 else None
        line = self._get_line(if_stmt)

        pre_preds = {k for st in frontier for k in st.scalar_vars if k.startswith("pred:")}
        then_frontier, else_frontier = self._split_condition(cond, frontier, cpp_file, line, known_stream_vars)

        def branch_stmts(node: Optional[dict]) -> Tuple[List[dict], bool]:
            if node is None:
                return ([], False)
            if node.get("kind") == "CompoundStmt":
                return (node.get("inner", []), True)
            return ([node], False)

        collected_rets: List[AbstractState] = []
        collected_throws: List[AbstractState] = []
        collected_breaks: List[AbstractState] = []
        collected_conts: List[AbstractState] = []
        surviving: List[AbstractState] = []

        if then_node and then_frontier:
            ts, t_comp = branch_stmts(then_node)
            t_res = self._walk_stmts(
                ts, cpp_file, then_frontier,
                check_return_termination=check_return_termination,
                in_try_ctx=in_try_ctx,
                known_stream_vars=known_stream_vars,
                throw_collect=throw_collect,
                prune_locals=t_comp,
            )
            collected_rets.extend(t_res.return_exits)
            collected_throws.extend(t_res.throw_exits)
            collected_breaks.extend(t_res.break_exits)
            collected_conts.extend(t_res.continue_exits)
            surviving.extend(t_res.fallthrough)
        elif not then_node:
            surviving.extend(then_frontier)

        if else_node and else_frontier:
            es, e_comp = branch_stmts(else_node)
            e_res = self._walk_stmts(
                es, cpp_file, else_frontier,
                check_return_termination=check_return_termination,
                in_try_ctx=in_try_ctx,
                known_stream_vars=known_stream_vars,
                throw_collect=throw_collect,
                prune_locals=e_comp,
            )
            collected_rets.extend(e_res.return_exits)
            collected_throws.extend(e_res.throw_exits)
            collected_breaks.extend(e_res.break_exits)
            collected_conts.extend(e_res.continue_exits)
            surviving.extend(e_res.fallthrough)
        elif not else_node:
            surviving.extend(else_frontier)

        for bucket in (surviving, collected_rets, collected_throws, collected_breaks, collected_conts):
            for st in bucket:
                for k in [key for key in st.scalar_vars if key.startswith("pred:") and key not in pre_preds]:
                    st.scalar_vars.pop(k, None)

        return WalkResult(
            dedup_states(surviving),
            collected_rets,
            collected_throws,
            collected_breaks,
            collected_conts,
        )

    def _handle_do_stmt(
        self,
        do_stmt: dict,
        cpp_file: Path,
        frontier: List[AbstractState],
        check_return_termination: bool,
        in_try_ctx: bool,
        known_stream_vars: Optional[Set[str]] = None,
        throw_collect: Optional[List[AbstractState]] = None,
    ) -> Tuple[List[AbstractState], List[AbstractState], List[AbstractState]]:
        inner = do_stmt.get("inner", [])
        body_node = inner[0] if inner else None
        cond_node = inner[1] if len(inner) > 1 else None
        is_macro_do_while_false = is_false_literal_expr(cond_node)

        if not body_node or body_node.get("kind") != "CompoundStmt":
            for st in frontier:
                for ch in inner:
                    self._scan_expr_calls(ch, cpp_file, st, self._get_line(do_stmt), known_stream_vars)
            return (dedup_states(frontier), [], [])

        loop_stmts = body_node.get("inner", [])
        if is_macro_do_while_false:
            res = self._walk_stmts(
                loop_stmts, cpp_file, frontier,
                check_return_termination=check_return_termination,
                in_try_ctx=in_try_ctx,
                known_stream_vars=known_stream_vars,
                throw_collect=throw_collect,
                prune_locals=True,
            )
            exits = res.break_exits + res.fallthrough
            return (dedup_states(exits), res.return_exits, res.throw_exits)

        return self._run_fixed_point_loop(
            loop_stmts=loop_stmts,
            cond_nodes=[cond_node] if cond_node else [],
            frontier=frontier,
            cpp_file=cpp_file,
            include_zero_trip=False,
            cond_before_body=False,
            check_return_termination=check_return_termination,
            in_try_ctx=in_try_ctx,
            loop_line=self._get_line(do_stmt),
            known_stream_vars=known_stream_vars,
            throw_collect=throw_collect,
        )

    def _handle_loop_stmt(
        self,
        loop_stmt: dict,
        kind: str,
        cpp_file: Path,
        frontier: List[AbstractState],
        check_return_termination: bool,
        in_try_ctx: bool,
        known_stream_vars: Optional[Set[str]] = None,
        throw_collect: Optional[List[AbstractState]] = None,
    ) -> Tuple[List[AbstractState], List[AbstractState], List[AbstractState]]:
        children = loop_stmt.get("inner", [])
        body_node = next((ch for ch in children if ch.get("kind") == "CompoundStmt"), None)
        cond_nodes = [ch for ch in children if ch.get("kind") != "CompoundStmt"]
        loop_stmts = body_node.get("inner", []) if body_node else []
        include_zero = kind in ("WhileStmt", "ForStmt", "CXXForRangeStmt")
        return self._run_fixed_point_loop(
            loop_stmts=loop_stmts,
            cond_nodes=cond_nodes,
            frontier=frontier,
            cpp_file=cpp_file,
            include_zero_trip=include_zero,
            cond_before_body=True,
            check_return_termination=check_return_termination,
            in_try_ctx=in_try_ctx,
            loop_line=self._get_line(loop_stmt),
            known_stream_vars=known_stream_vars,
            throw_collect=throw_collect,
        )

    def _eval_loop_cond(
        self,
        cond_nodes: List[dict],
        states: List[AbstractState],
        cpp_file: Path,
        fallback_line: int,
        known_stream_vars: Optional[Set[str]],
    ) -> Tuple[List[AbstractState], List[AbstractState]]:
        cur = [s.clone() for s in states]
        exit_acc: List[AbstractState] = []
        for cn in cond_nodes:
            if not cur:
                break
            c_true, c_false = self._split_condition(cn, cur, cpp_file, self._get_line(cn, fallback_line), known_stream_vars)
            cur = c_true
            exit_acc.extend(c_false)
        # If there are no I/O or condition nodes separating exit, states can still exit normally
        if not exit_acc:
            exit_acc = [s.clone() for s in cur]
        return dedup_states(cur), dedup_states(exit_acc)

    def _run_fixed_point_loop(
        self,
        loop_stmts: List[dict],
        cond_nodes: List[dict],
        frontier: List[AbstractState],
        cpp_file: Path,
        include_zero_trip: bool,
        cond_before_body: bool,
        check_return_termination: bool,
        in_try_ctx: bool,
        loop_line: int = 1,
        known_stream_vars: Optional[Set[str]] = None,
        throw_collect: Optional[List[AbstractState]] = None,
    ) -> Tuple[List[AbstractState], List[AbstractState], List[AbstractState]]:
        visited_headers: Set[tuple] = set()
        worklist: List[AbstractState] = [s.clone() for s in frontier]
        exit_states: List[AbstractState] = []
        loop_returns: List[AbstractState] = []
        loop_throws: List[AbstractState] = []
        errs_start = len(self.diagnostics)
        has_io_cond = any(find_member_call_node(cn, ("Read", "Write", "WriteLast", "WritesDone")) is not None for cn in cond_nodes)

        if include_zero_trip:
            if has_io_cond and cond_before_body:
                _, zero_exits = self._eval_loop_cond(cond_nodes, frontier, cpp_file, loop_line, known_stream_vars)
                exit_states.extend(zero_exits)
            else:
                exit_states.extend(s.clone() for s in frontier)

        while worklist and len(visited_headers) < self.MAX_LOOP_STATES:
            cur = worklist.pop(0)
            key = cur.freeze_key()
            if key in visited_headers:
                continue
            visited_headers.add(key)

            step_list = [cur.clone()]
            if cond_before_body and cond_nodes:
                if has_io_cond:
                    step_list, c_exits = self._eval_loop_cond(cond_nodes, step_list, cpp_file, loop_line, known_stream_vars)
                    exit_states.extend(c_exits)
                else:
                    for st in step_list:
                        for cn in cond_nodes:
                            self._scan_expr_calls(cn, cpp_file, st, self._get_line(cn, loop_line), known_stream_vars)

            if loop_stmts and step_list:
                b_res = self._walk_stmts(
                    loop_stmts, cpp_file, step_list,
                    check_return_termination=check_return_termination,
                    in_try_ctx=in_try_ctx,
                    known_stream_vars=known_stream_vars,
                    throw_collect=throw_collect,
                    prune_locals=True,
                )
                loop_returns.extend(b_res.return_exits)
                loop_throws.extend(b_res.throw_exits)
                exit_states.extend(b_res.break_exits)
                iter_survivors = b_res.fallthrough + b_res.continue_exits
            else:
                iter_survivors = step_list

            if not cond_before_body and cond_nodes and iter_survivors:
                if has_io_cond:
                    iter_survivors, c_exits = self._eval_loop_cond(cond_nodes, iter_survivors, cpp_file, loop_line, known_stream_vars)
                    exit_states.extend(c_exits)
                else:
                    for st in iter_survivors:
                        for cn in cond_nodes:
                            self._scan_expr_calls(cn, cpp_file, st, self._get_line(cn, loop_line), known_stream_vars)

            for post_st in iter_survivors:
                if not cond_before_body or not has_io_cond:
                    exit_states.append(post_st.clone())
                if len(self.diagnostics) == errs_start and post_st.freeze_key() not in visited_headers:
                    worklist.append(post_st.clone())

        self.max_loop_configs_explored = max(self.max_loop_configs_explored, len(visited_headers))
        if worklist and any(st.freeze_key() not in visited_headers for st in worklist):
            self.incomplete_loops += 1
            self.emit_diagnostic(
                cpp_file.name, loop_line, 9, "warning",
                f"ANALYSIS_INCOMPLETE: Loop state exploration exceeded MAX_LOOP_STATES ({self.MAX_LOOP_STATES}).",
            )

        if not exit_states:
            return ([], loop_returns, loop_throws)
        return (dedup_states(exit_states), loop_returns, loop_throws)

    # ------------------------------------------------------------------------
    # Declaration & Expression Statement Scanning
    # ------------------------------------------------------------------------

    def _handle_decl_stmt(self, decl_stmt: dict, state: AbstractState, line: int,
                          cpp_file: Path, known_stream_vars: Optional[Set[str]] = None) -> List[AbstractState]:
        frontier = [state]
        for ch in decl_stmt.get("inner", []):
            if ch.get("kind") != "VarDecl":
                continue
            vname = ch.get("name")
            qtype = ch.get("type", {}).get("qualType", "")
            if vname and known_stream_vars is not None and _is_stream_qualtype(qtype):
                known_stream_vars.add(vname)
            if vname and _has_nullptr_literal(ch):
                for st in frontier:
                    st.stream_states[vname] = NULL_STATE
            io_node = find_member_call_node(ch, ("Write", "WriteLast", "Read", "WritesDone"))
            if vname and "WriteOptions" in qtype:
                for st in frontier:
                    if has_member_call(ch, "set_last_message"):
                        st.scalar_vars[vname] = "last_msg"
                    elif ch.get("inner"):
                        st.scalar_vars.pop(vname, None)
            elif vname and _is_status_qualtype(qtype):
                init_expr = ch["inner"][0] if ch.get("inner") else None
                for st in frontier:
                    st.scalar_vars[vname] = (
                        _classify_status_expr(init_expr, st.scalar_vars) if init_expr is not None else "OK"
                    )
            elif vname and io_node is not None and (_is_bool_qualtype(qtype) or "const bool" in qtype or "bool" in qtype or "auto" in qtype):
                ok_s, fail_s = self._split_observed_io(frontier, io_node, cpp_file, line, bind_bool_var=vname)
                return dedup_states(ok_s + fail_s)
            elif vname and ch.get("inner"):
                for st in frontier:
                    st.scalar_vars.pop(vname, None)

        out = []
        for st in frontier:
            self._scan_expr_calls(decl_stmt, cpp_file, st, line, known_stream_vars)
            out.append(st)
        return dedup_states(out)

    def _scan_expr_stmt(self, stmt: dict, cpp_file: Path, state: AbstractState,
                        line: int, known_stream_vars: Optional[Set[str]] = None) -> List[AbstractState]:
        """Handles statement-level expressions, splitting eagerly on `ok = stream->Op(...)` assignments."""
        unwrapped = _unwrap_cast_paren(stmt)
        if unwrapped.get("kind") == "BinaryOperator" and unwrapped.get("opcode") == "=":
            ch = unwrapped.get("inner", [])
            if len(ch) == 2:
                lhs_var = find_decl_ref_name(ch[0])
                lhs_qt = ch[0].get("type", {}).get("qualType", "")
                io_node = find_member_call_node(ch[1], ("Write", "WriteLast", "Read", "WritesDone"))
                if lhs_var and io_node is not None and _is_bool_qualtype(lhs_qt):
                    ok_s, fail_s = self._split_observed_io([state], io_node, cpp_file, line, bind_bool_var=lhs_var)
                    return dedup_states(ok_s + fail_s)
        self._scan_expr_calls(stmt, cpp_file, state, line, known_stream_vars)
        return [state]

    def _scan_expr_calls(self, node: dict, cpp_file: Path, state: AbstractState,
                         line: int, known_stream_vars: Optional[Set[str]] = None):
        if not isinstance(node, dict):
            return
        kind = node.get("kind", "")
        node_line = self._get_line(node, line)

        if kind == "LambdaExpr":
            lambda_owns_stream = (len(state.stream_states) == 0)
            body = next((ch for ch in node.get("inner", []) if ch.get("kind") == "CompoundStmt"), None)
            if body:
                lambda_init = AbstractState() if lambda_owns_stream else state
                l_res = self._walk_stmts(
                    body.get("inner", []), cpp_file, [lambda_init],
                    check_return_termination=lambda_owns_stream,
                    in_try_ctx=False,
                    known_stream_vars=known_stream_vars,
                    prune_locals=True,
                )
                if lambda_owns_stream and not l_res.terminated:
                    self._check_terminal_frontier(l_res.fallthrough, cpp_file, node_line, "at end of lambda")
            return

        if kind == "CXXThrowExpr":
            self._check_terminal_frontier(
                [state], cpp_file, node_line, "before uncaught throw",
                custom_msg=(
                    "Stream lifecycle leak (Level 1 exception unwinding): Stream '{stream_var}' destroyed by uncaught throw "
                    f"in non-terminal state '{{current_state}}'. Expected terminal state {sorted(self.terminal_states)} "
                    "(missing Finish()). Server HTTP/2 resources will leak."
                ),
            )
            return

        if kind == "BinaryOperator" and node.get("opcode") == "=":
            ch = node.get("inner", [])
            if len(ch) == 2:
                lhs_var = find_decl_ref_name(ch[0])
                lhs_qt = ch[0].get("type", {}).get("qualType", "")
                if lhs_var:
                    if find_member_call_node(ch[1], ("Write", "WriteLast", "Read", "WritesDone")) is None:
                        if not _is_status_qualtype(lhs_qt):
                            state.scalar_vars.pop(lhs_var, None)
                    if _has_nullptr_literal(ch[1]):
                        state.stream_states[lhs_var] = NULL_STATE
                    elif _is_status_qualtype(lhs_qt) or state.scalar_vars.get(lhs_var) in ("OK", "non_ok", "Unknown"):
                        state.scalar_vars[lhs_var] = _classify_status_expr(ch[1], state.scalar_vars)

        if kind == "CXXOperatorCallExpr":
            ch = node.get("inner", [])
            if (
                len(ch) == 3
                and ch[0].get("kind") == "DeclRefExpr"
                and (ch[0].get("referencedDecl", {}).get("name") == "operator=" or ch[0].get("name") == "operator=")
            ):
                lhs_var = find_decl_ref_name(ch[1])
                lhs_qt = ch[1].get("type", {}).get("qualType", "")
                if lhs_var and (_is_status_qualtype(lhs_qt) or state.scalar_vars.get(lhs_var) in ("OK", "non_ok", "Unknown")):
                    state.scalar_vars[lhs_var] = _classify_status_expr(ch[2], state.scalar_vars)
                elif lhs_var and "WriteOptions" in lhs_qt:
                    if has_member_call(ch[2], "set_last_message"):
                        state.scalar_vars[lhs_var] = "last_msg"
                    else:
                        state.scalar_vars.pop(lhs_var, None)

        if kind == "CXXMemberCallExpr":
            self._handle_member_call(node, cpp_file, state, node_line, known_stream_vars)
        elif kind == "CallExpr":
            self._handle_free_call(node, cpp_file, state, node_line)

        for child in node.get("inner", []):
            self._scan_expr_calls(child, cpp_file, state, node_line, known_stream_vars)

    def _handle_free_call(self, call_node: dict, cpp_file: Path, state: AbstractState, line: int):
        inner = call_node.get("inner", [])
        if inner and inner[0].get("kind") == "CXXDependentScopeMemberExpr":
            dep_member = inner[0].get("member")
            if dep_member in self.STREAM_IO_OPS:
                stream_var = find_decl_ref_name(inner[0]) or next(iter(state.stream_states.keys()), "stream")
                outcome = "OK" if dep_member == "Finish" else "ok"
                self._step_op(state, stream_var, dep_member, outcome, [], cpp_file, line)

    def _handle_member_call(self, call_node: dict, cpp_file: Path, state: AbstractState,
                            line: int, known_stream_vars: Optional[Set[str]] = None):
        inner = call_node.get("inner", [])
        if not inner or inner[0].get("kind") != "MemberExpr":
            return
        m_expr = inner[0]
        member_name = m_expr.get("name", "")
        caller_name = find_decl_ref_name(m_expr)
        call_qt = call_node.get("type", {}).get("qualType", "")
        args = [find_decl_ref_name(arg_node) for arg_node in inner[1:] if find_decl_ref_name(arg_node)]

        # Case A: Stub RPC stream initialization
        if member_name in self.method_names:
            is_io_name = member_name in self.STREAM_IO_OPS
            returns_grpc_stream = _is_stream_qualtype(call_qt)
            is_known_stream_receiver = bool(caller_name and known_stream_vars and caller_name in known_stream_vars)
            if returns_grpc_stream and not is_known_stream_receiver:
                state.stream_states["stream"] = self.initial_state
                return
            if not call_qt or "<dependent type>" in call_qt:
                is_stub_caller = caller_name and ("stub" in caller_name.lower() or "client" in caller_name.lower())
                if not is_io_name or not state.stream_states or is_stub_caller:
                    state.stream_states["stream"] = self.initial_state
                    return
            elif not is_io_name and not is_known_stream_receiver:
                state.stream_states["stream"] = self.initial_state
                return

        # Case B: Smart-pointer `.reset()` modeled via DFSM Reset edge -> NULL_STATE
        if member_name == "reset" and caller_name:
            if caller_name in state.stream_states or (known_stream_vars and caller_name in known_stream_vars):
                cur_st = state.stream_states.get(caller_name, self.initial_state)
                if cur_st in self.dfsm_terminal_states:
                    state.stream_states[caller_name] = NULL_STATE
                else:
                    # Keep non-terminal unless already finished so caller error handling mirrors pointer reset semantics
                    state.stream_states[caller_name] = NULL_STATE
                return

        # Case C: WriteOptions `.set_last_message()` / `.clear_last_message()`
        if member_name == "set_last_message":
            if caller_name:
                state.scalar_vars[caller_name] = "last_msg"
            return
        if member_name == "clear_last_message":
            if caller_name:
                state.scalar_vars.pop(caller_name, None)
            return

        # Case D: Level-2 Protobuf oneof / optional field setters & clearers
        for setter_key, (group_key, case_num) in self.payload_groups.items():
            if setter_key in member_name:
                if caller_name:
                    state.payload_states.setdefault(caller_name, {})[group_key] = case_num
                return
        if member_name.startswith("clear_") and caller_name:
            target = member_name[len("clear_"):]
            if target in self._group_names:
                state.payload_states.get(caller_name, {}).pop(target, None)
                return
            if target in self.payload_groups:
                grp, _ = self.payload_groups[target]
                state.payload_states.get(caller_name, {}).pop(grp, None)
                return

        # Case E: TryCancel() -> DFSM TryCancel transition (client) or advisory warning (server)
        if member_name == "TryCancel":
            base_inner = m_expr.get("inner", [])
            base_qt = base_inner[0].get("type", {}).get("qualType", "") if base_inner else ""
            if self.protocol.get("role") == "server" or "ServerContext" in base_qt:
                self.emit_diagnostic(
                    cpp_file.name, line, 9, "warning",
                    "SERVER_TRY_CANCEL_ADVISORY: ServerContext::TryCancel() is excluded from normal termination; "
                    "gRPC 1.72.0 advises returning grpc::Status::CANCELLED from the handler instead.",
                )
                return
            for svar, st_name in list(state.stream_states.items()):
                if st_name not in self.dfsm_terminal_states:
                    self._step_op(state, svar, "TryCancel", "ok", [], cpp_file, line, emit_errors=False)
            return

        # Case F: Unobserved stream operations (observed boolean calls are split before reaching here)
        if member_name in self.STREAM_IO_OPS:
            stream_var = caller_name or "stream"
            op = member_name
            if member_name in ("Write", "WriteLast"):
                has_last_opt = (
                    member_name == "WriteLast"
                    or any(state.scalar_vars.get(a) == "last_msg" for a in args)
                    or any(has_member_call(arg_node, "set_last_message") for arg_node in inner[1:])
                )
                op = "WriteLast" if has_last_opt else "Write"
            outcome = "OK" if op == "Finish" else "ok"
            self._step_op(state, stream_var, op, outcome, args, cpp_file, line)

    def _get_line(self, node: dict, fallback: int = 1) -> int:
        for key in ("range", "loc"):
            sub = node.get(key, {})
            targets = [sub.get("begin", {})] if key == "range" else [sub]
            for base in targets:
                if "line" in base:
                    return base["line"]
                for loc_kind in ("expansionLoc", "spellingLoc"):
                    if loc_kind in base and "line" in base[loc_kind]:
                        return base[loc_kind]["line"]
        return fallback


def main():
    root_dir = Path(__file__).resolve().parent.parent
    demo_dir = Path(__file__).resolve().parent / "regression" / "wenet_demo"
    spec_file = root_dir / "datasets" / "02_unmodified_oss" / "contracts" / "recognize_client.session.json"
    if not spec_file.exists():
        print(f"Error: Specification file not found: {spec_file}")
        sys.exit(1)

    checker = ClangSessionChecker(spec_path=spec_file)
    all_passed = True
    for fname, expect in [("client_good.cpp", True), ("client_bad_ordering.cpp", False), ("client_bad_unfinalized.cpp", False)]:
        fpath = demo_dir / fname
        if not fpath.exists():
            continue
        if checker.analyze_file(fpath) != expect:
            all_passed = False
    sys.exit(0 if all_passed else 1)


if __name__ == "__main__":
    main()
