# src/kehrnel/api/compatibility/v1/aql/transformers/pipeline_builder.py

from typing import Dict, Any, List, Optional
import json
import re
from datetime import datetime
from kehrnel.engine.domains.openehr.aql.aql_to_ast import AQLToASTParser
from ..scalar_functions import is_function_condition, scalar_function
from ..predicate_expressions import any_truth, compare, has_value, is_temporal_function, logical
from .condition_processor import ConditionProcessor
from ..contains_clause import (
    build_shortened_contains_condition,
    build_shortened_row_fanout_spec,
)
from .value_formatter import ValueFormatter
from .format_resolver import FormatResolver
import uuid
from bson import Binary

TEMPLATE_PATTERNS = {
    # Mapping of archetype IDs to template name patterns for fallback matching
    # Used when archetype resolver cannot find numeric codes in database
    "openEHR-EHR-COMPOSITION.vaccination_list.v0": ["Sample Immunization List", "vaccination", "immunization"],
    "openEHR-EHR-COMPOSITION.tumour.v0": ["T-IGR-TUMOUR-SUMMARY", "tumour", "tumor"],
    "openEHR-EHR-COMPOSITION.encounter.v1": ["encounter", "visit"]
}


class PipelineBuilder:
    """
    Builds individual MongoDB aggregation pipeline stages.
    """

    def __init__(self, ehr_alias: str, composition_alias: str, schema_config: Dict[str, str],
                 format_resolver: FormatResolver, context_map: Dict[str, Dict], let_variables: Dict[str, Any] = None,
                 version_alias: str | None = None, compatibility_match: bool = False):
        self.ehr_alias = ehr_alias
        self.composition_alias = composition_alias
        self.version_alias = version_alias
        self.schema_config = schema_config
        self.format_resolver = format_resolver
        self.context_map = context_map
        self.let_variables = let_variables or {}
        self.format = schema_config.get('format', 'full')
        # When True, the legacy/compatibility match shape is produced: composition
        # filters are merged into a single composition-array key (yielding $all when
        # several apply) and scalar fields stay flat, instead of being split into
        # explicit top-level $and branches. This mirrors the historical pipeline that
        # the compatibility contract tests depend on. The newer (raw_aql) feature
        # path keeps the $and-branch shape.
        self.compatibility_match = compatibility_match
        
        # Use the provided FormatResolver (which should have ArchetypeResolver configured)
        self.format_resolver = format_resolver
        
        self.condition_processor = ConditionProcessor(
            ehr_alias, composition_alias, schema_config, format_resolver, let_variables, version_alias=version_alias
        )
        self.value_formatter = ValueFormatter()
        self._projection_source_cache: Dict[str, Optional[Dict[str, Any]]] = {}
        self._projection_source_cache_hits = 0
        self._projection_source_cache_misses = 0
        self._original_temporal_columns: Dict[str, str] = {}

    def _root_path_regex(self) -> str:
        separator = self.schema_config.get("separator", ":") or ":"
        return rf"^[^{re.escape(separator)}]+$"

    async def build_match_stage(self, ast: Dict[str, Any], ehr_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """Build a safe candidate predicate without merging different clinical leaves."""
        cp = self.condition_processor
        async def candidate(node):
            if not node:
                return {}
            op = str(node.get("operator") or "").upper()
            if op in {"AND", "OR"}:
                children = [await candidate(c) for c in self._iter_where_children(node)]
                if op == "OR" and any(not c for c in children):
                    return {}
                children = [c for c in children if c]
                return {"$" + op.lower(): children} if children else {}
            # Identifier sets are exact top-level matches and can use an index
            # before any clinical node scans. Keep the residual evaluator too.
            if op == "MATCHES" and node.get("path") in {
                "ehr_id", f"{self.ehr_alias}/ehr_id/value", f"{self.composition_alias}/uid/value"
            } and isinstance(node.get("value"), (list, dict)):
                path = node["path"]
                field = self.schema_config.get("comp_id", "comp_id") if path == f"{self.composition_alias}/uid/value" else self.schema_config.get("ehr_id", "ehr_id")
                values = self._format_condition_value(path, node["value"])
                return {field: {"$in": list(values.values()) if isinstance(values, dict) else values}}
            from ..scalar_decoding import requires_decoding
            if requires_decoding(node.get("path")):
                return {}  # Decoded RM values are compared by the exact evaluator.
            # Negative array predicates are only safe after binding an instance.
            if is_function_condition(node) or op in {"NOT", "NOT EXISTS", "!=", "<>", "MATCHES"} or self._path_operand_path(node.get("value")):
                return {}
            # Temporal values can be BSON dates or lexical RM values. Only
            # exact contextual comparison may exclude those rows.
            value = node.get("value")
            identifier = node.get("path") in {"ehr_id", f"{self.ehr_alias}/ehr_id/value", f"{self.composition_alias}/uid/value"}
            if self._supports_exact_row_correlation() and not identifier and (isinstance(value, datetime) or isinstance(value, str) and self.value_formatter._is_iso_date_string(value)):
                return {}
            path = node.get("path")
            if not path:
                raise NotImplementedError("Unsupported WHERE expression; no predicate was discarded.")
            direct = cp._build_top_level_condition(path, op, node.get("value"))
            if direct:
                return direct
            leaf = await cp._create_elem_match_for_single_condition(path.split('/')[0], node)
            return {self.schema_config['composition_array']: cp._wrap_elem_match(leaf)}

        conditions = []
        if ehr_id is not None:
            conditions.append({self.schema_config.get("ehr_id", "ehr_id"):
                self.value_formatter.format_id_value(ehr_id, self.schema_config.get("ehr_id_encoding", "string"))})
        where = await candidate(ast.get("where"))
        if where:
            conditions.append(where)
        contains = await self._process_contains_clause(ast.get("contains"))
        if contains:
            conditions.append({self.schema_config['composition_array']: contains})
        return {"$match": conditions[0] if len(conditions) == 1 else {"$and": conditions} if conditions else {}}

    def _is_negated_condition(self, condition: Dict[str, Any]) -> bool:
        return isinstance(condition, dict) and "$not" in condition

    def _top_level_field_present(self, match_conditions: Dict[str, Any], field: str) -> bool:
        if field in match_conditions:
            return True
        for branch in match_conditions.get("$and", []) or []:
            if isinstance(branch, dict) and field in branch:
                return True
        return False

    def _append_and_condition(self, target: Dict[str, Any], condition: Dict[str, Any]) -> None:
        """Combine ``condition`` with ``target`` through an explicit top-level $and."""
        if not condition:
            return
        if not target:
            target.update(condition)
            return
        if "$and" in target and len(target) == 1:
            target["$and"].append(condition)
            return
        existing = dict(target)
        target.clear()
        target["$and"] = [existing, condition]

    def _can_flat_merge_field(self, existing: Any, incoming: Any) -> bool:
        """Two conditions on the same top-level field can be merged into a single
        operator dictionary only when both are operator dictionaries that do not
        share any operator keys (e.g. combining ``$gte`` with ``$lt``)."""
        if not isinstance(existing, dict) or not isinstance(incoming, dict):
            return False
        if "$regex" in existing or "$regex" in incoming:
            return False
        if "$not" in existing or "$not" in incoming:
            return False
        return not (set(existing) & set(incoming))

    def _merge_top_level_match_conditions(self, target: Dict[str, Any], condition: Dict[str, Any]) -> None:
        if not condition:
            return

        if not target:
            target.update(condition)
            return

        # Logical containers are merged as a whole to preserve their semantics.
        if "$and" in target or "$or" in target or "$and" in condition or "$or" in condition:
            if "$and" in target and len(target) == 1:
                target["$and"].append(condition)
                return
            existing = dict(target)
            target.clear()
            target["$and"] = [existing, condition]
            return

        # Otherwise merge field-by-field, keeping a flat top-level $match when
        # the involved field names are distinct or can be safely combined.
        for field_name, value in condition.items():
            if field_name not in target:
                target[field_name] = value
            elif self._can_flat_merge_field(target[field_name], value):
                target[field_name] = {**target[field_name], **value}
            else:
                existing = dict(target)
                target.clear()
                target["$and"] = [existing, condition]
                return

    def _merge_composition_conditions(self, existing: Dict, new: Dict) -> Dict:
        """
        Properly merges two composition-level conditions that might be $elemMatch or $all.
        If both conditions target the same p-value, merge them into a single $elemMatch.
        """
        # Helper function to extract p-value from a condition
        def get_p_value(condition):
            if "$elemMatch" in condition:
                elem_match = condition["$elemMatch"]
                
                # Handle direct p field
                if "p" in elem_match:
                    p_val = elem_match["p"]
                    if isinstance(p_val, str):
                        return p_val
                    elif isinstance(p_val, dict) and "$regex" in p_val:
                        return p_val["$regex"]
                
                # Handle p field inside $and array
                elif "$and" in elem_match:
                    for and_condition in elem_match["$and"]:
                        if "p" in and_condition:
                            p_val = and_condition["p"]
                            if isinstance(p_val, str):
                                return p_val
                            elif isinstance(p_val, dict) and "$regex" in p_val:
                                return p_val["$regex"]
            return None
        
        # Helper function to extract all conditions from $elemMatch 
        def extract_conditions(condition):
            if "$elemMatch" in condition:
                elem_match = condition["$elemMatch"]
                if "$and" in elem_match:
                    # Flatten $and array into individual conditions
                    conditions = {}
                    for and_condition in elem_match["$and"]:
                        conditions.update(and_condition)
                    return conditions
                else:
                    return elem_match
            return {}
        
        # Check if both conditions are $elemMatch targeting the same p-value
        if "$elemMatch" in existing and "$elemMatch" in new:
            existing_p = get_p_value(existing)
            new_p = get_p_value(new)
            
            # If they target the same p-value, merge into single $elemMatch
            if existing_p and new_p and existing_p == new_p:
                # Extract all conditions from both elemMatch
                existing_conditions = extract_conditions(existing)
                new_conditions = extract_conditions(new)
                
                # Merge all conditions
                merged_conditions = {}
                merged_conditions.update(existing_conditions)
                merged_conditions.update(new_conditions)
                
                # Ensure we use the exact p-value match (not regex) when possible
                if existing_p:
                    merged_conditions["p"] = existing_p
                
                return {"$elemMatch": merged_conditions}
            else:
                # Different p-values, use $all
                return {"$all": [existing, new]}
        
        # If existing is $all and new is $elemMatch, add to the $all array
        elif "$all" in existing and "$elemMatch" in new:
            existing_all = existing["$all"]
            return {"$all": existing_all + [new]}
        
        # If existing is $elemMatch and new is $all, add existing to new's $all array
        elif "$elemMatch" in existing and "$all" in new:
            new_all = new["$all"]
            return {"$all": [existing] + new_all}
        
        # If both are $all, combine their arrays
        elif "$all" in existing and "$all" in new:
            return {"$all": existing["$all"] + new["$all"]}
        
        # Default fallback - this shouldn't happen in normal operation
        else:
            return {"$all": [existing, new]}

    def build_let_stage(self) -> Optional[Dict[str, Any]]:
        """
        Constructs the $addFields stage for LET variables.
        This stage adds computed fields to documents based on LET expressions.
        
        Returns:
            Optional[Dict[str, Any]]: MongoDB $addFields stage or None if no LET clause
        """
        if not self.let_variables:
            return None
        
        add_fields = {}
        
        for var_name, expression in self.let_variables.items():
            # Remove $ prefix for field name (MongoDB field names don't use $)
            field_name = var_name.lstrip('$')
            
            # Resolve the expression to MongoDB aggregation expression
            resolved_expression = self._resolve_expression(expression, "let")
            add_fields[field_name] = resolved_expression
        
        return {"$addFields": add_fields}

    @staticmethod
    def _safe_string_expr(expr: Any) -> Dict[str, Any]:
        return {
            "$cond": [
                {"$eq": [{"$type": expr}, "string"]},
                expr,
                "",
            ]
        }

    @staticmethod
    def _string_expr(expr: Any) -> Any:
        if isinstance(expr, dict) and set(expr) == {"$literal"}:
            literal = expr["$literal"]
            if isinstance(literal, str) and not literal.startswith("$"):
                return literal
        if isinstance(expr, str) and not expr.startswith("$"):
            return expr
        return {
            "$cond": [
                {"$in": [{"$type": expr}, ["missing", "null"]]},
                "",
                {"$toString": expr},
            ]
        }

    @staticmethod
    def _numeric_expr(expr: Any) -> Any:
        if isinstance(expr, (int, float)):
            return expr
        if isinstance(expr, str) and re.fullmatch(r"-?\d+", expr.strip()):
            return int(expr.strip())
        if isinstance(expr, str) and re.fullmatch(r"-?\d+\.\d+", expr.strip()):
            return float(expr.strip())
        return {"$toInt": {"$ifNull": [expr, 0]}}

    def _split_function_args(self, args_text: str) -> List[str]:
        args: List[str] = []
        current: List[str] = []
        depth = 0
        quote: Optional[str] = None
        escaped = False

        for char in str(args_text or ""):
            if quote:
                current.append(char)
                if escaped:
                    escaped = False
                elif char == "\\":
                    escaped = True
                elif char == quote:
                    quote = None
                continue

            if char in {"'", '"'}:
                quote = char
                current.append(char)
            elif char in "([{":
                depth += 1
                current.append(char)
            elif char in ")]}":
                depth = max(0, depth - 1)
                current.append(char)
            elif char == "," and depth == 0:
                args.append("".join(current).strip())
                current = []
            else:
                current.append(char)

        tail = "".join(current).strip()
        if tail:
            args.append(tail)
        if (args and not tail) or any(not arg for arg in args) or depth or quote:
            raise ValueError("Malformed scalar function arguments.")
        return args

    def _parse_function_arg(self, arg_text: str) -> Dict[str, Any]:
        arg = str(arg_text or "").strip()
        if arg.startswith("$"):
            raise NotImplementedError("Parameters inside scalar function arguments are not supported yet.")
        return AQLToASTParser("")._parse_column_value(arg)

    def _first_matching_node_value(
        self,
        nodes_expr: Any,
        *,
        path_field: str,
        path_regex_pattern: Any,
        data_path: str,
        name_predicates: Optional[List[Dict[str, str]]] = None,
    ) -> Dict[str, Any]:
        return {
            "$let": {
                "vars": {
                    "node": (
                        {"$first": self._matching_nodes_expr(
                            nodes_expr,
                            path_field=path_field,
                            path_regex_pattern=path_regex_pattern,
                            name_predicates=name_predicates,
                            limit=1,
                        )}
                        if name_predicates else self._first_matching_node_expr(
                            nodes_expr,
                            path_field=path_field,
                            path_regex_pattern=path_regex_pattern,
                        )
                    )
                },
                "in": f"$$node.{data_path}",
            }
        }

    def _matching_nodes_expr(
        self,
        nodes_expr: Any,
        *,
        path_field: str,
        path_regex_pattern: Any,
        name_predicates: Optional[List[Dict[str, str]]] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        conditions: List[Dict[str, Any]] = [{
            "$regexMatch": {
                "input": self._safe_string_expr(f"$$node.{path_field}"),
                "regex": path_regex_pattern,
            }
        }]
        for predicate in name_predicates or []:
            code = str(predicate["code"])
            node_path = self._safe_string_expr(f"$$node.{path_field}")
            ancestor_path = self._safe_string_expr(f"$$ancestor.{path_field}")
            ancestor_conditions: List[Dict[str, Any]] = [
                {"$eq": [{"$first": {"$split": [ancestor_path, self.schema_config.get("separator", ":")]}}, code]},
                {"$eq": [f"$$ancestor.{self.format_resolver._data_path(['name', 'value'])}", predicate["name"]]},
                {"$eq": [self._fanout_alias_path_expr(node_path, code), self._fanout_alias_path_expr(ancestor_path, code)]},
            ]
            if self._supports_exact_row_correlation():
                instance_field = self.schema_config.get("path_instance_field", "pi")
                ancestor_conditions.append({"$eq": [
                    self._fanout_alias_instance_expr(node_path, f"$$node.{instance_field}", code),
                    self._fanout_alias_instance_expr(ancestor_path, f"$$ancestor.{instance_field}", code),
                ]})
            conditions.append({"$gt": [{"$size": {"$filter": {
                "input": nodes_expr,
                "as": "ancestor",
                "cond": {"$and": ancestor_conditions},
            }}}, 0]})
        filter_expr = {
            "$filter": {
                "input": nodes_expr,
                "as": "node",
                "cond": conditions[0] if len(conditions) == 1 else {"$and": conditions},
            }
        }
        if limit is not None:
            filter_expr["$filter"]["limit"] = limit
        return filter_expr

    def _first_matching_node_expr(
        self,
        nodes_expr: Any,
        *,
        path_field: str,
        path_regex_pattern: Any,
    ) -> Dict[str, Any]:
        return {
            "$first": self._matching_nodes_expr(
                nodes_expr,
                path_field=path_field,
                path_regex_pattern=path_regex_pattern,
                limit=1,
            )
        }

    def _project_first_value_from_nodes(
        self,
        nodes_expr: Any,
        *,
        data_path: str,
    ) -> Dict[str, Any]:
        return {
            "$first": {
                "$map": {
                    "input": nodes_expr,
                    "as": "node",
                    "in": f"$$node.{data_path}",
                }
            }
        }

    def _project_all_values_from_nodes(
        self,
        nodes_expr: Any,
        *,
        data_path: str,
    ) -> Dict[str, Any]:
        return {
            "$filter": {
                "input": {
                    "$map": {
                        "input": nodes_expr,
                        "as": "node",
                        "in": f"$$node.{data_path}",
                    }
                },
                "as": "value",
                "cond": {"$ne": ["$$value", None]},
            }
        }

    def _wrap_scalar_value_as_array(self, value_expr: Any) -> Dict[str, Any]:
        return {
            "$filter": {
                "input": [value_expr],
                "as": "value",
                "cond": {"$ne": ["$$value", None]},
            }
        }

    def _stable_serialize(self, value: Any) -> str:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, default=str)

    def projection_source_cache_stats(self) -> Dict[str, int]:
        return {
            "entries": len(self._projection_source_cache),
            "hits": self._projection_source_cache_hits,
            "misses": self._projection_source_cache_misses,
        }

    def _projection_source_resolution_cache_key(
        self,
        aql_path: str,
        fanout_spec: Optional[Dict[str, Any]],
    ) -> str:
        return self._stable_serialize(
            {
                "aql_path": aql_path,
                "fanout": fanout_spec or None,
            }
        )

    def _projection_cache_key(self, source: Dict[str, Any]) -> str:
        return self._stable_serialize(
            {
                "nodes_expr": source.get("nodes_expr"),
                "path_field": source.get("path_field"),
                "path_regex_pattern": source.get("path_regex_pattern"),
            }
        )

    def _exact_lookup_field_expr(self, path_regex_pattern: Any) -> Optional[Any]:
        if not isinstance(path_regex_pattern, dict):
            return None
        pieces = path_regex_pattern.get("$concat")
        if not isinstance(pieces, list) or len(pieces) < 3:
            return None
        if pieces[0] != "^":
            return None
        if pieces[-1] != {"$literal": "$"}:
            return None

        field_pieces = pieces[1:-1]
        if not field_pieces:
            return None
        if len(field_pieces) == 1:
            return field_pieces[0]
        return {"$concat": field_pieces}

    def _node_lookup_expr_from_source(self, source: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if source.get("nodes_expr") != f"${self.schema_config['composition_array']}":
            return None
        if source.get("path_field") != self.schema_config["path_field"]:
            return None
        field_expr = self._exact_lookup_field_expr(source.get("path_regex_pattern"))
        if field_expr is None:
            return None
        return {
            "$getField": {
                "field": field_expr,
                "input": "$__nodes_by_path",
            }
        }

    def build_projection_path_lookup_stage(
        self,
        plan: Optional[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        if not plan or not plan.get("needs_path_lookup"):
            return None
        nodes_field = self.schema_config["composition_array"]
        path_field = self.schema_config["path_field"]
        return {
            "$addFields": {
                "__nodes_by_path": {
                    "$arrayToObject": {
                        "$map": {
                            "input": {
                                "$reverseArray": {
                                    "$filter": {
                                        "input": {"$ifNull": [f"${nodes_field}", []]},
                                        "as": "node",
                                        "cond": {"$eq": [{"$type": f"$$node.{path_field}"}, "string"]},
                                    }
                                }
                            },
                            "as": "node",
                            "in": {
                                "k": f"$$node.{path_field}",
                                "v": "$$node",
                            },
                        }
                    }
                }
            }
        }

    async def _get_row_fanout_spec(self, ast: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        from ..descendant_bindings import prepare_spec
        selected = await prepare_spec(self, ast)
        if selected is not None:
            return selected
        from ..bindings import has_positive_branches, build_binding_spec
        if has_positive_branches(ast.get("contains")):
            return await build_binding_spec(self, ast)
        if self.format != "shortened":
            return None
        return await build_shortened_row_fanout_spec(
            ast,
            ast.get("contains"),
            composition_alias=self.composition_alias,
            archetype_resolver=self.format_resolver.archetype_resolver,
            separator=self.schema_config.get("separator", ":"),
        )

    def _fanout_alias_path_expr(self, leaf_path_expr: Any, alias_code: str) -> Dict[str, Any]:
        separator = self.schema_config.get("separator", ":") or ":"
        return {
            "$let": {
                "vars": {
                    "parts": {"$split": [leaf_path_expr, separator]},
                },
                "in": {
                    "$let": {
                        "vars": {
                            "idx": {"$indexOfArray": ["$$parts", str(alias_code)]},
                        },
                        "in": {
                            "$cond": [
                                {"$gte": ["$$idx", 0]},
                                {
                                    "$reduce": {
                                        "input": {"$slice": ["$$parts", "$$idx", {"$size": "$$parts"}]},
                                        "initialValue": "",
                                        "in": {
                                            "$cond": [
                                                {"$eq": ["$$value", ""]},
                                                "$$this",
                                                {"$concat": ["$$value", separator, "$$this"]},
                                            ]
                                        },
                                    }
                                },
                                None,
                            ]
                        },
                    }
                },
            }
        }

    def _build_fanout_paths_document(self, spec: Dict[str, Any]) -> Dict[str, Any]:
        leaf_expr: Any = "$__fanout_nodes.p"
        target_alias = spec["target_alias"]
        alias_codes = spec.get("alias_codes", {})
        paths: Dict[str, Any] = {}
        for alias in spec.get("aliases", []):
            if alias == target_alias:
                paths[alias] = leaf_expr
            else:
                code = alias_codes.get(alias)
                if code is not None:
                    paths[alias] = self._fanout_alias_path_expr(leaf_expr, str(code))
        return paths

    def _supports_exact_row_correlation(self) -> bool:
        return str(self.schema_config.get("path_instance_mode") or "").strip().lower() == "chain"

    def _normalized_instance_array_expr(self, path_expr: Any, instance_expr: Any) -> Dict[str, Any]:
        separator = self.schema_config.get("separator", ":") or ":"
        return {
            "$let": {
                "vars": {
                    "parts": {"$split": [path_expr, separator]},
                    "instances": instance_expr,
                },
                "in": {
                    "$cond": [
                        {"$isArray": "$$instances"},
                        "$$instances",
                        {
                            "$map": {
                                "input": {"$range": [0, {"$size": "$$parts"}]},
                                "as": "idx",
                                "in": -1,
                            }
                        },
                    ]
                },
            }
        }

    def _fanout_alias_instance_expr(self, leaf_path_expr: Any, leaf_instance_expr: Any, alias_code: str) -> Dict[str, Any]:
        separator = self.schema_config.get("separator", ":") or ":"
        return {
            "$let": {
                "vars": {
                    "parts": {"$split": [leaf_path_expr, separator]},
                    "instances": self._normalized_instance_array_expr(leaf_path_expr, leaf_instance_expr),
                },
                "in": {
                    "$let": {
                        "vars": {
                            "idx": {"$indexOfArray": ["$$parts", str(alias_code)]},
                        },
                        "in": {
                            "$cond": [
                                {"$gte": ["$$idx", 0]},
                                {"$slice": ["$$instances", "$$idx", {"$size": "$$instances"}]},
                                None,
                            ]
                        },
                    }
                },
            }
        }

    def _build_fanout_instances_document(self, spec: Dict[str, Any]) -> Dict[str, Any]:
        instance_field = self.schema_config.get("path_instance_field", "pi")
        leaf_path_expr: Any = "$__fanout_nodes.p"
        leaf_instance_expr: Any = f"$__fanout_nodes.{instance_field}"
        target_alias = spec["target_alias"]
        alias_codes = spec.get("alias_codes", {})
        instances: Dict[str, Any] = {}
        for alias in spec.get("aliases", []):
            if alias == target_alias:
                instances[alias] = self._normalized_instance_array_expr(leaf_path_expr, leaf_instance_expr)
            else:
                code = alias_codes.get(alias)
                if code is not None:
                    instances[alias] = self._fanout_alias_instance_expr(leaf_path_expr, leaf_instance_expr, str(code))
        return instances

    def _build_fanout_regex_expr(self, alias_path_expr: Any, selector_codes: List[str]) -> Any:
        separator = self.schema_config.get("separator", ":") or ":"
        prefix = re.escape(separator).join(re.escape(str(code)) for code in reversed(selector_codes))
        pieces: List[Any] = ["^"]
        if prefix:
            pieces.extend([prefix, re.escape(separator)])
        escaped_alias = alias_path_expr
        for char in "\\. |+*?^$()[]{}".replace(" ", ""):
            escaped_alias = {"$replaceAll": {"input": escaped_alias, "find": {"$literal": char}, "replacement": {"$literal": "\\" + char}}}
        pieces.extend([escaped_alias, {"$literal": "$"}])
        return {"$concat": pieces}

    async def build_row_fanout_stages(self, ast: Dict[str, Any]) -> List[Dict[str, Any]]:
        from ..contains_predicates import build_contains_filter
        spec = await self._get_row_fanout_spec(ast)
        if spec and spec.get("mode") == "bindings":
            from ..bindings import build_binding_stages
            from ..descendant_bindings import stages
            bindings = build_binding_stages(self, spec)
            descendants = await stages(self, spec)
            if descendants:
                # This identity map depends only on the composition snapshot.
                # Compute it once before expanding named alias rows.
                bindings[0]["$set"].update(descendants.pop(0)["$set"])
            return [*bindings, *descendants]
        contains_filter = await build_contains_filter(self, ast, spec or {})
        if not spec:
            return [contains_filter] if contains_filter else []

        composition_array_field = self.schema_config["composition_array"]
        path_field = self.schema_config["path_field"]
        fanout_add_fields: Dict[str, Any] = {
            "__fanout_paths": self._build_fanout_paths_document(spec),
        }
        if self._supports_exact_row_correlation():
            fanout_add_fields["__fanout_instances"] = self._build_fanout_instances_document(spec)
        stages = [
            {
                "$addFields": {
                    "__fanout_nodes": {
                        "$filter": {
                            "input": f"${composition_array_field}",
                            "as": "node",
                            "cond": {
                                "$regexMatch": {
                                    "input": self._safe_string_expr(f"$$node.{path_field}"),
                                    "regex": spec["target_regex"],
                                }
                            },
                        }
                    }
                }
            },
            {"$unwind": "$__fanout_nodes"},
            {"$addFields": fanout_add_fields},
        ]
        if contains_filter:
            stages.append(contains_filter)
        return stages

    def _iter_where_children(self, node: Dict[str, Any]) -> List[Dict[str, Any]]:
        children = node.get("conditions")
        if isinstance(children, dict):
            return [child for child in children.values() if isinstance(child, dict)]
        if isinstance(children, list):
            return [child for child in children if isinstance(child, dict)]
        return []

    def _where_has_row_sensitive_alias(self, node: Dict[str, Any] | None, spec: Dict[str, Any]) -> bool:
        if not isinstance(node, dict) or not node:
            return False

        operator = str(node.get("operator") or "").upper()
        if operator in {"AND", "OR"}:
            return any(self._where_has_row_sensitive_alias(child, spec) for child in self._iter_where_children(node))

        path = node.get("path")
        if not isinstance(path, str) or "/" not in path:
            return False
        alias = path.split("/", 1)[0].strip()
        return bool(alias and alias != self.composition_alias and alias in set(spec.get("full_aliases", [])))

    def _format_condition_value(self, path: str, value: Any) -> Any:
        if value is None:
            return None
        if path in {"ehr_id", f"{self.ehr_alias}/ehr_id/value"}:
            return self.value_formatter.format_id_value(
                value,
                self.schema_config.get("ehr_id_encoding", "string"),
            )
        if path == f"{self.composition_alias}/uid/value":
            return self.value_formatter.format_id_value(
                value,
                self.schema_config.get("composition_id_encoding", "string"),
            )
        return self.value_formatter.format_value(value)

    def _build_regex_predicate_expr(self, field_expr: Any, pattern: str) -> Dict[str, Any]:
        return {
            "$regexMatch": {
                "input": {"$toString": {"$ifNull": [field_expr, ""]}},
                "regex": pattern,
            }
        }

    def _build_aql_like_pattern(self, value: Any) -> str:
        parts = ["^"]
        for char in str(value):
            if char == "*":
                parts.append(".*")
            elif char == "?":
                parts.append(".")
            else:
                parts.append(re.escape(char))
        parts.append("$")
        return "".join(parts)

    def _build_matches_pattern(self, value: Any) -> str:
        if isinstance(value, dict):
            values = [value.get(str(idx)) for idx in range(len(value))]
            escaped = [re.escape(str(item)) for item in values if item is not None]
            if escaped:
                return rf"^(?:{'|'.join(escaped)})$"
        if isinstance(value, list):
            escaped = [re.escape(str(item)) for item in value if item is not None]
            if escaped:
                return rf"^(?:{'|'.join(escaped)})$"
        return str(value)

    def _build_value_predicate_expr(
        self,
        field_expr: Any,
        operator: str,
        value: Any,
        *,
        preformatted: bool = False,
    ) -> Optional[Dict[str, Any]]:
        op = str(operator or "").upper()
        if not preformatted and op in {"=", "!=", "<>", ">", "<", ">=", "<="} and isinstance(value, str) and self.value_formatter._is_iso_date_string(value):
            # Keep lexical precision visible to the temporal evaluator.
            return compare(field_expr, {"$literal": value}, op, temporal=True)
        formatted_value = value if preformatted else self.value_formatter.format_value(value)
        comparison_value = formatted_value
        if not preformatted and isinstance(formatted_value, str):
            comparison_value = {"$literal": formatted_value}

        if op in {"=", "!=", "<>", ">", "<", ">=", "<="}:
            return compare(field_expr, comparison_value, op)
        if op == "LIKE":
            return {"$cond": [has_value(field_expr), self._build_regex_predicate_expr(field_expr, self._build_aql_like_pattern(formatted_value)), None]}
        if op == "MATCHES":
            if isinstance(formatted_value, (list, dict)):
                values = list(formatted_value.values()) if isinstance(formatted_value, dict) else formatted_value
                return {"$cond": [has_value(field_expr), {"$cond": [
                    {"$in": [field_expr, {"$literal": values}]}, True,
                    None if None in values else False,
                ]}, None]}
            return self._build_regex_predicate_expr(field_expr, self._build_matches_pattern(formatted_value))
        return None

    def _combine_exprs(self, operator: str, exprs: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        if not exprs:
            return None
        if len(exprs) == 1:
            return exprs[0]
        return {operator: exprs}

    def _build_direct_field_condition_expr(self, path: str, field_expr: Any, operator: str, value: Any) -> Optional[Dict[str, Any]]:
        from ..scalar_decoding import canonical_scalar
        field_expr = canonical_scalar(self, path, field_expr)
        op = str(operator or "").upper()
        if op == "EXISTS":
            return has_value(field_expr)
        if op == "NOT EXISTS":
            return {"$not": [has_value(field_expr)]}
        identifier = path in {"ehr_id", f"{self.ehr_alias}/ehr_id/value", f"{self.composition_alias}/uid/value"}
        if not identifier and op in {"=", "!=", "<>", ">", "<", ">=", "<="} and isinstance(value, str) and self.value_formatter._is_iso_date_string(value):
            return compare(field_expr, {"$literal": value}, op, temporal=True)
        formatted = self._format_condition_value(path, value)
        return self._build_value_predicate_expr(
            field_expr,
            op,
            {"$literal": formatted} if op in {"=", "!=", "<>", ">", "<", ">=", "<="} else formatted,
            preformatted=True,
        )

    @staticmethod
    def _path_operand_path(value: Any) -> Optional[str]:
        if (
            isinstance(value, dict)
            and value.get("type") == "dataMatchPath"
            and isinstance(value.get("path"), str)
            and "/" in value["path"]
        ):
            return value["path"]
        return None

    def _resolve_row_match_direct_field_expr(self, path: str) -> Optional[str]:
        if path in {"ehr_id", f"{self.ehr_alias}/ehr_id/value"}:
            return f"${self.schema_config.get('ehr_id', 'ehr_id')}"
        document_field = self.format_resolver.resolve_document_field(path)
        if document_field:
            return f"${document_field}"
        return None

    def _build_candidate_correlation_expr(
        self,
        spec: Dict[str, Any],
        variable_alias: str,
        *,
        candidate_path_expr: Any,
        candidate_instance_expr: Any,
    ) -> Optional[Dict[str, Any]]:
        if not self._supports_exact_row_correlation():
            return None

        if spec.get("mode") == "bindings":
            from ..bindings import ancestry_match
            slot = spec["slots"].get(variable_alias)
            if slot is None:
                return None
            ref = f"$__binding_nodes.{slot}"
            return ancestry_match(self, candidate_path_expr, candidate_instance_expr,
                                  f"{ref}.{self.schema_config['path_field']}",
                                  f"{ref}.{self.schema_config.get('path_instance_field', 'pi')}")

        alias_index = spec.get("alias_index") or {}
        target_alias = spec.get("target_alias")
        target_index = alias_index.get(target_alias)
        variable_index = alias_index.get(variable_alias)
        if variable_index is None or target_index is None:
            return None

        anchor_alias = variable_alias if variable_index <= target_index else target_alias
        anchor_code = (spec.get("full_alias_codes") or {}).get(anchor_alias)
        if anchor_code is None:
            return None

        return {
            "$and": [
                {
                    "$eq": [
                        self._fanout_alias_path_expr(candidate_path_expr, str(anchor_code)),
                        f"$__fanout_paths.{anchor_alias}",
                    ]
                },
                {
                    "$eq": [
                        self._fanout_alias_instance_expr(candidate_path_expr, candidate_instance_expr, str(anchor_code)),
                        f"$__fanout_instances.{anchor_alias}",
                    ]
                },
            ]
        }

    async def _build_path_comparison_expr(self, left, right, operator, spec, nodes_expr):
        async def operand(path, variable):
            pattern, data = await self.format_resolver.translate_aql_path(path)
            if pattern is None:
                raise NotImplementedError("Mixed metadata/path comparisons are not supported yet")
            alias = path.split("/", 1)[0]
            from ..descendant_bindings import entry_for, node_ref, correlations_for_path
            selected = entry_for(spec, path)
            if selected:
                return [node_ref(selected)], f"$${variable}.{data}", alias
            filt = self._matching_nodes_expr(nodes_expr, path_field=self.schema_config['path_field'],
                path_regex_pattern=pattern, name_predicates=await self.format_resolver.name_predicates(path))
            correlation = self._build_candidate_correlation_expr(spec, alias,
                candidate_path_expr=f"$$node.{self.schema_config['path_field']}",
                candidate_instance_expr=f"$$node.{self.schema_config.get('path_instance_field','pi')}")
            conditions = await correlations_for_path(self, spec, path,
                f"$$node.{self.schema_config['path_field']}",
                f"$$node.{self.schema_config.get('path_instance_field', 'pi')}")
            if correlation:
                conditions.append(correlation)
            if conditions:
                filt = {"$filter": {"input": filt, "as": "node", "cond": {"$and": conditions}}}
            return filt, f"$${variable}.{data}", alias
        lhs, lv, la = await operand(left, "left")
        rhs, rv, ra = await operand(right, "right")
        comparison = self._build_value_predicate_expr(lv, operator, rv, preformatted=True)
        if comparison is None:
            raise NotImplementedError("Unsupported path comparison")
        # Match the shared named ancestor (including the alias itself), rather
        # than comparing values from unrelated occurrences of the same path.
        def ancestry(alias):
            out = []
            while alias and alias not in out:
                out.append(alias); alias = (self.context_map.get(alias) or {}).get('parent')
            return out
        common = next((a for a in ancestry(la) if a in ancestry(ra)), None)
        archetype = (self.context_map.get(common) or {}).get('archetype_id')
        if archetype:
            code = await self.format_resolver.archetype_resolver.get_archetype_code(archetype)
            if code is not None:
                pf, pi = self.schema_config['path_field'], self.schema_config.get('path_instance_field','pi')
                comparison = logical('AND', [comparison,
                    {'$eq': [self._fanout_alias_path_expr(f'$$left.{pf}', str(code)), self._fanout_alias_path_expr(f'$$right.{pf}', str(code))]},
                    {'$eq': [self._fanout_alias_instance_expr(f'$$left.{pf}', f'$$left.{pi}', str(code)), self._fanout_alias_instance_expr(f'$$right.{pf}', f'$$right.{pi}', str(code))]},
                ])
        return any_truth({'$map': {'input': lhs, 'as': 'left', 'in':
            any_truth({'$map': {'input': rhs, 'as': 'right', 'in': comparison}})}})

    async def _build_leaf_row_match_expr(
        self,
        condition: Dict[str, Any],
        spec: Dict[str, Any],
        *,
        nodes_expr: Any,
    ) -> Optional[Dict[str, Any]]:
        path = condition.get("path")
        operator = str(condition.get("operator") or "").upper()
        if not isinstance(path, str) or not operator:
            return None
        if is_function_condition(condition):
            return await self._build_function_condition_expr(condition, spec)
        rhs = self._path_operand_path(condition.get("value"))
        if rhs is not None:
            return await self._build_path_comparison_expr(path, rhs, operator, spec, nodes_expr)

        direct_field_expr = self._resolve_row_match_direct_field_expr(path)
        if direct_field_expr is not None:
            return self._build_direct_field_condition_expr(path, direct_field_expr, operator, condition.get("value"))

        try:
            path_regex_pattern, data_path = await self.format_resolver.translate_aql_path(path)
        except Exception:
            return None

        if path_regex_pattern is None:
            return self._build_direct_field_condition_expr(path, f"${data_path}", operator, condition.get("value"))

        from ..descendant_bindings import entry_for, node_ref, correlations_for_path
        bound = entry_for(spec, path)
        if bound:
            field = node_ref(bound) + "." + data_path
            return self._build_direct_field_condition_expr(path, field, operator, condition.get("value"))
        variable_alias = path.split("/", 1)[0].strip()
        path_field = self.schema_config["path_field"]
        instance_field = self.schema_config.get("path_instance_field", "pi")
        conds: List[Dict[str, Any]] = [
            {
                "$regexMatch": {
                    "input": self._safe_string_expr(f"$$node.{path_field}"),
                    "regex": path_regex_pattern,
                }
            }
        ]
        correlation_expr = self._build_candidate_correlation_expr(
            spec,
            variable_alias,
            candidate_path_expr=f"$$node.{path_field}",
            candidate_instance_expr=f"$$node.{instance_field}",
        )
        if correlation_expr is not None:
            conds.append(correlation_expr)
        conds.extend(await correlations_for_path(self, spec, path, f"$$node.{path_field}", f"$$node.{instance_field}"))

        filter_expr = self._combine_exprs("$and", conds)
        if filter_expr is None:
            return None
        selected = {"$filter": {"input": self._matching_nodes_expr(nodes_expr,
            path_field=path_field, path_regex_pattern=path_regex_pattern,
            name_predicates=await self.format_resolver.name_predicates(path)),
            "as": "node", "cond": filter_expr}}
        if operator in {"EXISTS", "NOT EXISTS"}:
            exists = {"$anyElementTrue": [{"$map": {"input": selected, "as": "node", "in": has_value(f"$$node.{data_path}")}}]}
            return {"$not": [exists]} if operator == "NOT EXISTS" else exists
        from ..scalar_decoding import canonical_scalar
        field = canonical_scalar(self, path, f"$$node.{data_path}")
        value_expr = self._build_value_predicate_expr(field, operator, condition.get("value"))
        if value_expr is None:
            return None
        return any_truth({"$map": {"input": selected, "as": "node", "in": value_expr}})

    async def _build_row_where_expr(
        self,
        node: Dict[str, Any] | None,
        spec: Dict[str, Any],
        *,
        nodes_expr: Any,
    ) -> Optional[Dict[str, Any]]:
        if not isinstance(node, dict) or not node:
            return None

        operator = str(node.get("operator") or "").upper()
        if operator == "NOT":
            children = self._iter_where_children(node)
            if len(children) != 1:
                raise NotImplementedError("Unsupported NOT expression")
            expression = await self._build_row_where_expr(children[0], spec, nodes_expr=nodes_expr)
            if expression is None:
                raise NotImplementedError("Unsupported expression inside NOT")
            return logical("NOT", [expression])
        if operator in {"AND", "OR"}:
            child_exprs: List[Dict[str, Any]] = []
            children = self._iter_where_children(node)
            for child in children:
                child_expr = await self._build_row_where_expr(child, spec, nodes_expr=nodes_expr)
                if child_expr is None:
                    raise NotImplementedError("Unsupported WHERE expression in exact instance filtering.")
                child_exprs.append(child_expr)
            return logical(operator, child_exprs)

        return await self._build_leaf_row_match_expr(node, spec, nodes_expr=nodes_expr)

    async def _build_function_condition_expr(self, condition, spec):
        operator = str(condition.get("operator") or "").upper()
        mongo_op = {"=": "$eq", "!=": "$ne", "<>": "$ne", ">": "$gt", ">=": "$gte", "<": "$lt", "<=": "$lte"}.get(operator)
        if not mongo_op:
            raise NotImplementedError("Scalar function predicates require a comparison operator.")
        left_spec = condition.get("expression") or AQLToASTParser("")._parse_column_value(condition["path"])
        right_spec = condition.get("value")
        if not isinstance(right_spec, dict):
            right_spec = {"type": "literal", "value": right_spec}
        from ..function_bindings import expression
        existential = await expression(self, left_spec, right_spec, condition, spec)
        if existential is not None:
            return existential
        left = await self._build_value_projection_expr(left_spec, spec)
        right = await self._build_value_projection_expr(right_spec, spec)
        return compare(left, right, operator, temporal=is_temporal_function(left_spec) or is_temporal_function(right_spec))

    async def build_row_exact_match_stage(self, ast: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if not self._supports_exact_row_correlation():
            def has_function(node):
                return isinstance(node, dict) and (is_function_condition(node) or node.get("operator") == "NOT" or any(has_function(c) for c in self._iter_where_children(node)))
            if has_function(ast.get("where")):
                raise NotImplementedError("Scalar function predicates and NOT require shortened storage with full occurrence identity.")
            return None

        spec = await self._get_row_fanout_spec(ast)
        if not ast.get("where"):
            return None
        def needs_exact(node):
            if not isinstance(node, dict):
                return False
            if is_function_condition(node) or node.get('operator') in {'NOT', 'EXISTS', 'NOT EXISTS', '!=', '<>'}:
                return True
            value = node.get("value")
            identifier = node.get("path") in {"ehr_id", f"{self.ehr_alias}/ehr_id/value", f"{self.composition_alias}/uid/value"}
            if not identifier and (isinstance(value, datetime) or isinstance(value, str) and self.value_formatter._is_iso_date_string(value)):
                return True
            path = node.get('path')
            return (isinstance(path, str) and (node.get('value') is None or self._resolve_row_match_direct_field_expr(path) is None)) or any(needs_exact(c) for c in self._iter_where_children(node))
        if not spec and not needs_exact(ast['where']):
            return None
        spec = spec or {}

        row_expr = await self._build_row_where_expr(
            ast.get("where"),
            spec,
            nodes_expr=f"${self.schema_config['composition_array']}",
        )
        if row_expr is None:
            raise NotImplementedError("This WHERE expression has no exact implementation.")
        return {"$match": {"$expr": {"$eq": [row_expr, True]}}}

    async def _build_fanout_aware_projection(
        self,
        aql_path: str,
        data_path: str,
        spec: Dict[str, Any],
    ) -> Optional[Any]:
        source = await self._build_fanout_aware_projection_source(aql_path, data_path, spec)
        if source is None:
            return None
        if source["kind"] == "direct":
            return source["expr"]
        return self._first_matching_node_value(
            source["nodes_expr"],
            path_field=source["path_field"],
            path_regex_pattern=source["path_regex_pattern"],
            data_path=source["data_path"],
        )

    async def _build_fanout_aware_projection_source(
        self,
        aql_path: str,
        data_path: str,
        spec: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        if aql_path in spec.get("_function_values", {}):
            return {"kind": "direct", "expr": spec["_function_values"][aql_path]}
        from ..descendant_bindings import entry_for, node_ref
        bound = entry_for(spec, aql_path)
        if bound:
            return {"kind": "direct", "expr": {"$ifNull": [node_ref(bound) + "." + data_path, None]}}
        variable = aql_path.split("/", 1)[0]
        if variable not in set(spec.get("aliases", [])):
            return None

        selector_codes = await self.format_resolver.get_selector_codes(aql_path)
        if spec.get("mode") == "bindings" and not selector_codes:
            return {"kind":"direct", "expr":{"$ifNull":[f"$__binding_nodes.{spec['slots'][variable]}.{data_path}",None]}}
        if variable == spec.get("target_alias") and not selector_codes:
            return {
                "kind": "direct",
                "expr": f"$__fanout_nodes.{data_path}",
            }

        # A missing OR operand has no anchor. Use a nonmatching string while
        # the occurrence predicate independently excludes every candidate.
        anchor = {"$ifNull":[f"$__fanout_paths.{variable}", ""]} if spec.get("mode") == "bindings" else f"$__fanout_paths.{variable}"
        regex_expr = self._build_fanout_regex_expr(anchor, selector_codes)
        return {
            "kind": "filtered",
            "nodes_expr": {"$filter": {
                "input": f"${self.schema_config['composition_array']}", "as": "node",
                "cond": self._build_candidate_correlation_expr(
                    spec, variable,
                    candidate_path_expr=f"$$node.{self.schema_config['path_field']}",
                    candidate_instance_expr=f"$$node.{self.schema_config.get('path_instance_field', 'pi')}",
                ) or True,
            }},
            "path_field": self.schema_config["path_field"],
            "path_regex_pattern": regex_expr,
            "data_path": data_path,
        }

    async def _resolve_projection_source(
        self,
        aql_path: str,
        fanout_spec: Optional[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        if (fanout_spec or {}).get("_function_values") is not None:
            return await self._resolve_projection_source_uncached(aql_path, fanout_spec)
        cache_key = self._projection_source_resolution_cache_key(aql_path, fanout_spec)
        if cache_key in self._projection_source_cache:
            self._projection_source_cache_hits += 1
            return self._projection_source_cache[cache_key]

        self._projection_source_cache_misses += 1
        source = await self._resolve_projection_source_uncached(aql_path, fanout_spec)
        self._projection_source_cache[cache_key] = source
        return source

    async def _resolve_projection_source_uncached(
        self,
        aql_path: str,
        fanout_spec: Optional[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        variable = aql_path.split('/')[0]
        if variable == self.ehr_alias:
            if 'ehr_id' in aql_path:
                return {
                    "kind": "direct",
                    "expr": f"${self.schema_config.get('ehr_id', 'ehr_id')}",
                }
            return None

        path_regex_pattern, data_path = await self.format_resolver.translate_aql_path(aql_path)
        if path_regex_pattern is None:
            return {
                "kind": "direct",
                "expr": f"${data_path}",
            }

        if fanout_spec:
            fanout_source = await self._build_fanout_aware_projection_source(
                aql_path,
                data_path,
                fanout_spec,
            )
            if fanout_source is not None:
                if "name/value" in aql_path or "," in aql_path:
                    fanout_source["name_predicates"] = await self.format_resolver.name_predicates(aql_path)
                return fanout_source

        return {
            "kind": "filtered",
            "nodes_expr": f"${self.schema_config['composition_array']}",
            "path_field": self.schema_config["path_field"],
            "path_regex_pattern": path_regex_pattern,
            "data_path": data_path,
            "name_predicates": (
                await self.format_resolver.name_predicates(aql_path)
                if "name/value" in aql_path or "," in aql_path else []
            ),
        }

    def _projection_expr_from_source(
        self,
        source: Dict[str, Any],
        *,
        projection_cache_plan: Optional[Dict[str, Any]] = None,
        data_path_override: Optional[str] = None,
    ) -> Any:
        data_path = data_path_override or source.get("data_path")
        if source["kind"] == "direct":
            return source["expr"]

        cache_ref = None
        if projection_cache_plan and not source.get("name_predicates"):
            cache_ref = (projection_cache_plan.get("refs") or {}).get(
                self._projection_cache_key(source)
            )

        if cache_ref:
            return f"{cache_ref}.{data_path}"

        if projection_cache_plan and not source.get("name_predicates") and projection_cache_plan.get("needs_path_lookup"):
            lookup_expr = self._node_lookup_expr_from_source(source)
            if lookup_expr is not None:
                return {
                    "$let": {
                        "vars": {"node": lookup_expr},
                        "in": f"$$node.{data_path}",
                    }
                }

        return self._first_matching_node_value(
            source["nodes_expr"],
            path_field=source["path_field"],
            path_regex_pattern=source["path_regex_pattern"],
            data_path=data_path,
            name_predicates=source.get("name_predicates"),
        )

    async def _build_data_path_projection_expr(
        self,
        aql_path: str,
        fanout_spec: Optional[Dict[str, Any]],
        *,
        projection_cache_plan: Optional[Dict[str, Any]] = None,
    ) -> Any:
        source = await self._resolve_projection_source(aql_path, fanout_spec)
        if not source:
            return None
        expression = self._projection_expr_from_source(
            source,
            projection_cache_plan=projection_cache_plan,
        )
        from ..scalar_decoding import canonical_scalar
        expression = canonical_scalar(self, aql_path, expression)
        if (fanout_spec or {}).get("mode") == "bindings":
            return {"$ifNull":[expression, None]}
        return expression

    async def _build_value_projection_expr(
        self,
        value_spec: Dict[str, Any],
        fanout_spec: Optional[Dict[str, Any]],
        *,
        projection_cache_plan: Optional[Dict[str, Any]] = None,
    ) -> Any:
        value_type = value_spec.get("type")
        if value_type == "literal":
            value = value_spec.get("value")
            return {"$literal": value} if isinstance(value, (str, dict, list)) else value
        if value_type == "dataMatchPath":
            aql_path = value_spec.get("path")
            if not aql_path:
                return None
            return await self._build_data_path_projection_expr(
                aql_path,
                fanout_spec,
                projection_cache_plan=projection_cache_plan,
            )
        if value_type == "functionCall":
            return await self._build_function_projection_expr(
                value_spec,
                fanout_spec,
                projection_cache_plan=projection_cache_plan,
            )
        raise NotImplementedError(f"Scalar operand type '{value_type}' is not supported.")

    async def _build_function_projection_expr(
        self,
        value_spec: Dict[str, Any],
        fanout_spec: Optional[Dict[str, Any]],
        *,
        projection_cache_plan: Optional[Dict[str, Any]] = None,
    ) -> Any:
        function = value_spec.get("function", {}) if isinstance(value_spec.get("function"), dict) else {}
        function_name = str(function.get("name") or "").upper()
        arg_specs = function.get("arguments")
        if arg_specs is None:
            arg_specs = [self._parse_function_arg(arg) for arg in self._split_function_args(str(function.get("args") or ""))]
        arg_exprs = [
            await self._build_value_projection_expr(
                arg_spec,
                fanout_spec,
                projection_cache_plan=projection_cache_plan,
            )
            for arg_spec in arg_specs
        ]

        if function_name == "LENGTH":
            if len(arg_exprs) != 1:
                raise ValueError("LENGTH expects one argument.")
            return {"$strLenCP": self._string_expr(arg_exprs[0])}

        if function_name == "CONCAT":
            if not arg_exprs:
                raise ValueError("CONCAT expects at least one argument.")
            return {"$concat": [self._string_expr(expr) for expr in arg_exprs]}

        if function_name in {"CONTAINS", "POSITION"}:
            if len(arg_exprs) != 2:
                raise ValueError(f"{function_name} expects two arguments.")
            values = [self._string_expr(expr) for expr in arg_exprs]
            index = {"$indexOfCP": values if function_name == "CONTAINS" else values[::-1]}
            return {"$gte": [index, 0]} if function_name == "CONTAINS" else {"$add": [index, 1]}

        if function_name == "CONCAT_WS":
            if len(arg_exprs) < 2:
                raise ValueError("CONCAT_WS expects a separator and at least one value.")
            separator, *values = [self._string_expr(expr) for expr in arg_exprs]
            pieces = []
            for value in values:
                if pieces:
                    pieces.append(separator)
                pieces.append(value)
            return {"$concat": pieces}

        if function_name == "SUBSTRING":
            if len(arg_exprs) not in {2, 3}:
                raise ValueError("SUBSTRING expects two or three arguments.")
            string_expr = self._string_expr(arg_exprs[0])
            start_expr = {
                "$max": [
                    {"$subtract": [self._numeric_expr(arg_exprs[1]), 1]},
                    0,
                ]
            }
            length_expr = self._numeric_expr(arg_exprs[2]) if len(arg_exprs) == 3 else {"$strLenCP": string_expr}
            return {"$substrCP": [string_expr, start_expr, length_expr]}

        return scalar_function(function_name, arg_exprs)

    def _parse_aggregate_columns(self, ast: Dict[str, Any]) -> List[Dict[str, Any]]:
        columns = ast.get("select", {}).get("columns", {})
        if not columns:
            return []

        aggregate_columns: List[Dict[str, Any]] = []

        for col_data in columns.values():
            value_spec = col_data.get("value", {}) if isinstance(col_data.get("value"), dict) else {}
            value_type = value_spec.get("type")
            if value_type != "aggregateFunctionCall":
                continue

            function = value_spec.get("function", {}) if isinstance(value_spec.get("function"), dict) else {}
            function_name = str(function.get("name", "")).upper()
            if function_name not in {"COUNT", "MIN", "MAX", "SUM", "AVG"}:
                raise NotImplementedError(
                    f"Aggregate function '{function_name or 'UNKNOWN'}' is not supported yet."
                )

            alias = col_data.get("alias")
            if not alias:
                alias = f"{function_name.lower()}Result"

            distinct = bool(re.match(r"^DISTINCT\s+", str(function.get("args", "")).strip(), flags=re.I))
            arg_text = re.sub(r"^DISTINCT\s+", "", str(function.get("args", "")).strip(), flags=re.I)
            if re.match(r"^[A-Za-z_]\w*\s*\(", arg_text):
                raise NotImplementedError("Aggregate arguments must be aliases or identified paths; nested scalar functions are not supported")
            if distinct and (function_name != "COUNT" or "/" not in arg_text):
                raise NotImplementedError("DISTINCT aggregate support requires COUNT with an explicit value path")

            aggregate_columns.append(
                {
                    "alias": alias,
                    "function_name": function_name,
                    "arg_text": arg_text,
                    "distinct": distinct,
                }
            )

        return aggregate_columns

    def _has_non_aggregate_projection(self, ast: Dict[str, Any]) -> bool:
        columns = ast.get("select", {}).get("columns", {})
        for col_data in columns.values():
            value_spec = col_data.get("value", {}) if isinstance(col_data.get("value"), dict) else {}
            if value_spec.get("type") != "aggregateFunctionCall":
                return True
        return False

    def has_mixed_aggregate_projection(self, ast: Dict[str, Any]) -> bool:
        return bool(self._parse_aggregate_columns(ast)) and self._has_non_aggregate_projection(ast)

    def _is_row_count_aggregate(self, aggregate: Dict[str, Any]) -> bool:
        if aggregate.get("function_name") != "COUNT":
            return False

        arg_text = str(aggregate.get("arg_text") or "").strip()
        return arg_text in {
            "",
            "*",
            self.ehr_alias,
            self.composition_alias,
            self.version_alias or "",
        } or arg_text in self.context_map

    def _aggregate_source_key(self, source: Dict[str, Any]) -> str:
        if source.get("kind") == "direct":
            return self._stable_serialize(
                {
                    "kind": "direct",
                    "expr": source.get("expr"),
                }
            )
        return self._stable_serialize(
            {
                "kind": "filtered",
                "nodes_expr": source.get("nodes_expr"),
                "path_field": source.get("path_field"),
                "path_regex_pattern": source.get("path_regex_pattern"),
                "data_path": source.get("data_path"),
                "name_predicates": source.get("name_predicates"),
            }
        )

    def _row_count_value(self, aggregate: Dict[str, Any], spec: Optional[Dict[str, Any]]) -> Any:
        slot = (spec or {}).get("slots", {}).get(aggregate.get("arg_text"))
        if slot:
            return {"$cond":[{"$ne":[{"$ifNull":[f"$__binding_nodes.{slot}",None]},None]},1,0]}
        return 1

    async def _resolve_aggregate_projection_source(
        self,
        aql_path: str,
        fanout_spec: Optional[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        # Resolve the value within the same bound occurrence as WHERE/SELECT.
        source = await self._resolve_projection_source(aql_path, fanout_spec)
        if source:
            source = {**source, "aql_path": aql_path}
        return source

    def _build_aggregate_values_array_expr(self, source: Dict[str, Any]) -> Dict[str, Any]:
        from ..scalar_decoding import canonical_scalar
        if source.get("kind") == "direct":
            return self._wrap_scalar_value_as_array(canonical_scalar(self, source.get("aql_path", ""), source["expr"]))
        values = self._project_all_values_from_nodes(
            self._matching_nodes_expr(
                source["nodes_expr"],
                path_field=source["path_field"],
                path_regex_pattern=source["path_regex_pattern"],
                name_predicates=source.get("name_predicates"),
            ),
            data_path=source["data_path"],
        )
        decoded = canonical_scalar(self, source.get("aql_path", ""), "$$scalarValue")
        return values if decoded == "$$scalarValue" else {"$map": {"input": values, "as": "scalarValue", "in": decoded}}

    def _build_group_accumulator(self, function_name: str, value_ref: Optional[str]) -> Dict[str, Any]:
        normalized_name = str(function_name or "").upper()
        if normalized_name == "COUNT":
            return {"$sum": 1}
        if normalized_name == "MIN":
            return {"$min": value_ref}
        if normalized_name == "MAX":
            return {"$max": value_ref}
        if normalized_name == "SUM":
            return {"$sum": value_ref}
        if normalized_name == "AVG":
            return {"$avg": value_ref}
        raise NotImplementedError(f"Aggregate function '{function_name or 'UNKNOWN'}' is not supported yet.")

    async def build_projection_cache_plan(self, ast: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        columns = ast.get("select", {}).get("columns", {})
        if not columns:
            return None

        fanout_spec = await self._get_row_fanout_spec(ast)
        candidates: Dict[str, Dict[str, Any]] = {}
        exact_lookup_count = 0

        for col_data in columns.values():
            value_spec = col_data.get("value", {})
            if value_spec.get("type") in {"variable", "aggregateFunctionCall", "functionCall"}:
                continue
            aql_path = value_spec.get("path")
            if not aql_path:
                continue

            source = await self._resolve_projection_source(aql_path, fanout_spec)
            if not source or source.get("kind") != "filtered":
                continue
            if self._node_lookup_expr_from_source(source) is not None:
                exact_lookup_count += 1

            cache_key = self._projection_cache_key(source)
            entry = candidates.setdefault(cache_key, {"source": source, "count": 0})
            entry["count"] += 1

        repeated = [
            (cache_key, entry)
            for cache_key, entry in candidates.items()
            if entry.get("count", 0) >= 2
        ]
        needs_path_lookup = exact_lookup_count >= 6
        if not repeated and not needs_path_lookup:
            return None

        cached_nodes: Dict[str, Any] = {}
        cache_refs: Dict[str, str] = {}
        for index, (cache_key, entry) in enumerate(repeated):
            cache_id = f"c{index}"
            source = entry["source"]
            lookup_expr = self._node_lookup_expr_from_source(source)
            if lookup_expr is not None:
                cached_nodes[cache_id] = lookup_expr
                needs_path_lookup = True
            else:
                cached_nodes[cache_id] = self._first_matching_node_expr(
                    source["nodes_expr"],
                    path_field=source["path_field"],
                    path_regex_pattern=source["path_regex_pattern"],
                )
            cache_refs[cache_key] = f"$__projection_cache.{cache_id}"

        return {
            "fields": {"__projection_cache": cached_nodes},
            "refs": cache_refs,
            "saved_scans": sum(entry["count"] - 1 for _, entry in repeated),
            "group_count": len(repeated),
            "needs_path_lookup": needs_path_lookup,
            "exact_lookup_sources": exact_lookup_count,
        }

    def build_projection_cache_stage(
        self,
        plan: Optional[Dict[str, Any]],
    ) -> Optional[Dict[str, Any]]:
        if not plan or not isinstance(plan.get("fields"), dict) or not plan["fields"]:
            return None
        return {"$addFields": plan["fields"]}

    async def build_project_stage(
        self,
        ast: Dict[str, Any],
        *,
        projection_cache_plan: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Constructs the $project stage from the SELECT clause."""
        columns = ast.get("select", {}).get("columns", {})
        if not columns:
            return None

        fanout_spec = await self._get_row_fanout_spec(ast)
        self._original_temporal_columns = {}
        projection = {"_id": 0}
        for col_data in columns.values():
            alias = col_data.get("alias")
            value_spec = col_data.get("value", {})
            value_type = value_spec.get("type")
            
            # Check if this is a variable reference
            if value_type == "variable":
                var_name = value_spec.get("name")
                if not alias:
                    alias = var_name.lstrip('$')  # Use variable name as alias
                
                # Reference the field created by the LET stage
                field_name = var_name.lstrip('$')
                projection[alias] = f"${field_name}"
                continue

            if value_type == "aggregateFunctionCall":
                continue

            if value_type == "functionCall":
                function = value_spec.get("function", {}) if isinstance(value_spec.get("function"), dict) else {}
                if not alias:
                    alias = f"{str(function.get('name') or 'function').lower()}Result"
                projection[alias] = await self._build_function_projection_expr(
                    value_spec,
                    fanout_spec,
                    projection_cache_plan=projection_cache_plan,
                )
                continue

            if value_type == "literal":
                if not alias:
                    alias = "literal"
                projection[alias] = {"$literal": value_spec.get("value")}
                continue
            
            # Handle regular path-based columns
            aql_path = value_spec.get("path")
            if not aql_path:
                continue
                
            if not alias:  # If no alias, use a more descriptive default based on full path
                path_parts = aql_path.split('/')
                if len(path_parts) >= 2:
                    # Use variable + field name, e.g., "e_ehr_id" or "c_name"
                    alias = f"{path_parts[0]}_{path_parts[1]}"
                else:
                    alias = path_parts[-1]

            projection[alias] = await self._build_data_path_projection_expr(
                aql_path,
                fanout_spec,
                projection_cache_plan=projection_cache_plan,
            )
            # Keep the BSON date in the visible field until ORDER BY, DISTINCT
            # and pagination finish. Fresh RPS nodes retain the source text;
            # expose it only in the final result row.
            if (
                aql_path == f"{self.composition_alias}/context/start_time/value"
                and not self.has_mixed_aggregate_projection(ast)
                and not ast.get("select", {}).get("distinct")
            ):
                source = await self._resolve_projection_source(aql_path, fanout_spec)
                data_path = source.get("data_path") if source else None
                if source and source["kind"] != "direct" and isinstance(data_path, str) and "." in data_path:
                    hidden = f"__aql_original_temporal_{len(self._original_temporal_columns)}"
                    while hidden in projection or hidden in (col.get("alias") for col in columns.values()):
                        hidden += "_"
                    projection[hidden] = self._projection_expr_from_source(
                        source,
                        projection_cache_plan=projection_cache_plan,
                        data_path_override=data_path.rsplit(".", 1)[0] + "._rps_original_value",
                    )
                    self._original_temporal_columns[alias] = hidden
            from ..result_objects import object_projection
            projection[alias] = await object_projection(self, aql_path, projection[alias], fanout_spec, ast)
        from ..result_objects import share_object_source
        share_object_source(projection)
        return {"$project": projection}

    def original_temporal_result_stages(self) -> List[Dict[str, Any]]:
        if not self._original_temporal_columns:
            return []
        return [
            {"$set": {
                alias: {"$ifNull": [f"${hidden}", f"${alias}"]}
                for alias, hidden in self._original_temporal_columns.items()
            }},
            {"$unset": list(self._original_temporal_columns.values())},
        ]

    def build_sort_stage(self, ast: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        Constructs the $sort stage from the ORDER BY clause.
        
        Returns:
            Optional[Dict[str, Any]]: MongoDB $sort stage or None if no ORDER BY clause
        """
        order_by = ast.get("orderBy", {})
        columns = order_by.get("columns") if isinstance(order_by, dict) and isinstance(order_by.get("columns"), dict) else order_by

        # Check if orderBy exists and has columns
        if not isinstance(columns, dict) or not columns:
            return None
            
        sort_spec = {}
        projected_aliases = {
            col.get("value", {}).get("path"): col.get("alias")
            for col in ast.get("select", {}).get("columns", {}).values()
            if isinstance(col, dict) and isinstance(col.get("value"), dict) and col.get("alias")
        }
        projected_alias_names = {alias for alias in projected_aliases.values() if alias}
        
        for col_data in columns.values():
            aql_path = col_data.get("path")
            variable = col_data.get("variable")
            direction = col_data.get("direction", "ASC").upper()
            
            field_name = None
            
            # Handle LET variable references in ORDER BY
            if variable:
                # Use the field name created by the LET stage
                field_name = variable.lstrip('$')
            elif aql_path:
                if "/" not in aql_path and aql_path in projected_alias_names:
                    raise ValueError(
                        f"ORDER BY projection alias '{aql_path}' is not supported; use the full AQL path instead."
                    )
                projected_alias = projected_aliases.get(aql_path)
                if projected_alias:
                    field_name = projected_alias
                else:
                    direct_field = self.format_resolver.resolve_document_field(aql_path)
                    if direct_field:
                        field_name = direct_field
            
            if not field_name and aql_path:
                # Convert AQL path to MongoDB field name using same logic as projection
                path_parts = aql_path.split('/')
                if len(path_parts) >= 2:
                    # Use variable + field name, e.g., "e_ehr_id" or "c_name"
                    field_name = f"{path_parts[0]}_{path_parts[1]}"
                else:
                    field_name = path_parts[-1]
            
            if not field_name:
                continue
                
            # Convert direction to MongoDB sort value
            sort_direction = 1 if direction == "ASC" else -1
            sort_spec[field_name] = sort_direction
            
        return {"$sort": sort_spec} if sort_spec else None

    async def _process_contains_clause(self, contains_clause: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        Processes the CONTAINS clause to generate composition filtering conditions.
        
        Args:
            contains_clause: The CONTAINS clause from the AST
            
        Returns:
            MongoDB condition to filter compositions based on structure requirements
        """
        if not contains_clause:
            return None

        if self.format == "shortened":
            shortened_condition = await build_shortened_contains_condition(
                contains_clause,
                self.format_resolver.archetype_resolver,
                archetype_id_field=None,
                path_field=self.schema_config.get("path_field", "p"),
                data_field=self.schema_config.get("data_field", "data"),
                separator=self.schema_config.get("separator", ":"),
                positive_only=True,
            )
            if shortened_condition:
                return shortened_condition

        rmType = contains_clause.get("rmType")
        predicate = contains_clause.get("predicate")
        if rmType != "COMPOSITION" and contains_clause.get("contains"):
            return await self._process_contains_clause(contains_clause.get("contains"))

        # Handle COMPOSITION level filtering
        if rmType == "COMPOSITION" and predicate:
            path = predicate.get("path")
            operator = predicate.get("operator")
            value = predicate.get("value")

            if path == "archetype_node_id" and operator == "=" and value:
                if self.format == "shortened":
                    return {"$elemMatch": {self.schema_config.get("path_field", "p"): {"$regex": self._root_path_regex()}}}
                return {
                    "$elemMatch": {
                        "p": {"$regex": f"^.*{value}.*$"}
                    }
                }

        return None

    def build_skip_stage(self, ast: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Constructs the $skip stage from OFFSET when present."""
        offset_value = ast.get("offset")
        if offset_value is None:
            return None

        try:
            offset_int = int(offset_value)
            if offset_int < 0:
                raise ValueError(f"OFFSET value must be non-negative, got: {offset_int}")
            if offset_int == 0:
                return None
            return {"$skip": offset_int}
        except (ValueError, TypeError) as e:
            raise ValueError(f"Invalid OFFSET value: {offset_value}. Must be a non-negative integer.") from e

    def build_limit_stage(self, ast: Dict[str, Any], *, default_limit: Optional[int] = None) -> Optional[Dict[str, Any]]:
        """
        Constructs the $limit stage from the LIMIT clause.
        
        Returns:
            Optional[Dict[str, Any]]: MongoDB $limit stage or None if no LIMIT clause
        """
        limit_value = ast.get("limit")
        
        # Check if limit exists and is a positive integer
        if limit_value is None:
            limit_value = default_limit
        if limit_value is None:
            return None
            
        try:
            limit_int = int(limit_value)
            if limit_int <= 0:
                raise ValueError(f"LIMIT value must be a positive integer greater than zero, got: {limit_int}")
            return {"$limit": limit_int}
        except (ValueError, TypeError) as e:
            raise ValueError(f"Invalid LIMIT value: {limit_value}. Must be a positive integer.") from e

    async def _build_independent_aggregate_stages(
        self, ast: Dict[str, Any], aggregates: List[Dict[str, Any]],
        project_stage: Optional[Dict[str, Any]] = None,
        group_id: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """Summarize each source independently before combining bound rows.

        Unwinding two paths would multiply their values. Keep per-row arrays
        instead, and weight averages by the number of numeric values, including
        when one observation contains more matching descendants than another.
        """
        fields = project_stage["$project"] if project_stage is not None else {}
        group = {"_id": group_id}
        output = {"_id": 0, **{field: f"$_id.{field}" for field in (group_id or {})}}
        fanout = await self._get_row_fanout_spec(ast)
        # Reuse the resolved array for repeated aggregates over the same source.
        sources = {}
        for index, aggregate in enumerate(aggregates):
            alias, function = aggregate["alias"], aggregate["function_name"]
            value_key, count_key = f"a{index}", f"n{index}"
            if self._is_row_count_aggregate(aggregate):
                # Mixed projections remove private binding fields before
                # grouping, so preserve optional alias presence in that row.
                hidden = f"__aggregate_presence_{index}"
                while hidden in fields:
                    hidden += "_"
                presence = self._row_count_value(aggregate, fanout)
                fields[hidden] = {"$literal":1} if presence == 1 else presence
                group[value_key] = {"$sum": f"${hidden}"}
                output[alias] = f"${value_key}"
                continue
            arg = str(aggregate.get("arg_text") or "").strip()
            if "/" not in arg:
                raise NotImplementedError("Path-based aggregate functions require a full AQL path argument.")
            source = await self._resolve_aggregate_projection_source(arg, fanout)
            if not source:
                raise NotImplementedError(f"Unable to resolve aggregate source path '{arg}'.")
            source_key = self._aggregate_source_key(source)
            if source_key not in sources:
                hidden = f"__aggregate_source_{len(sources)}"
                while hidden in fields:
                    hidden += "_"
                fields[hidden] = self._build_aggregate_values_array_expr(source)
                sources[source_key] = f"${hidden}"
            values = sources[source_key]
            if aggregate.get("distinct"):
                group[value_key] = {"$push": values}
                output[alias] = {"$size": {"$reduce": {
                    "input": f"${value_key}", "initialValue": [],
                    "in": {"$setUnion": ["$$value", "$$this"]},
                }}}
            elif function == "COUNT":
                group[value_key] = {"$sum": {"$size": values}}
                output[alias] = f"${value_key}"
            elif function in {"MIN", "MAX"}:
                operator = "$" + function.lower()
                group[value_key] = {operator: {operator: values}}
                output[alias] = {"$ifNull": [f"${value_key}", None]}
            else:
                numeric = {"$filter": {"input": values, "as": "value", "cond": {"$isNumber": "$$value"}}}
                group[value_key] = {"$sum": {"$sum": numeric}}
                group[count_key] = {"$sum": {"$size": numeric}}
                total = f"${value_key}" if function == "SUM" else {"$divide": [f"${value_key}", f"${count_key}"]}
                output[alias] = {"$cond": [{"$gt": [f"${count_key}", 0]}, total, None]}
        stages = [{"$group": group}, {"$project": output}]
        if project_stage is None:
            stages.insert(0, {"$project": {"_id": 0, **fields}})
        return stages

    async def build_aggregate_stages(self, ast: Dict[str, Any]) -> List[Dict[str, Any]]:
        """
        Constructs aggregation stages for SELECT clauses composed entirely of supported aggregate functions.

        Supported aggregate queries must project only aggregate functions.
        Different source paths are summarized independently within each binding.
        """
        aggregate_columns = self._parse_aggregate_columns(ast)
        if not aggregate_columns:
            return []
        if self._has_non_aggregate_projection(ast):
            return []

        aggregate_aliases = [aggregate["alias"] for aggregate in aggregate_columns]
        row_count_aggregates = [aggregate for aggregate in aggregate_columns if self._is_row_count_aggregate(aggregate)]
        value_aggregates = [aggregate for aggregate in aggregate_columns if aggregate not in row_count_aggregates]

        if not value_aggregates:
            group_stage = {"$group": {"_id": None}}
            fanout = await self._get_row_fanout_spec(ast)
            for aggregate in row_count_aggregates:
                group_stage["$group"][aggregate["alias"]] = {"$sum": self._row_count_value(aggregate, fanout)}
            return [
                group_stage,
                {
                    "$project": {
                        "_id": 0,
                        **{alias: 1 for alias in aggregate_aliases},
                    }
                },
            ]

        if row_count_aggregates:
            return await self._build_independent_aggregate_stages(ast, aggregate_columns)

        first_aggregate = value_aggregates[0]
        first_arg = str(first_aggregate.get("arg_text") or "").strip()
        if "/" not in first_arg:
            raise NotImplementedError(
                "Path-based aggregate functions currently require a full AQL path argument."
            )

        source = await self._resolve_aggregate_projection_source(first_arg, await self._get_row_fanout_spec(ast))
        if not source:
            raise NotImplementedError(
                f"Unable to resolve aggregate source path '{first_arg}'."
            )

        source_key = self._aggregate_source_key(source)
        for aggregate in value_aggregates[1:]:
            arg_text = str(aggregate.get("arg_text") or "").strip()
            if "/" not in arg_text:
                raise NotImplementedError(
                    "Path-based aggregate functions currently require a full AQL path argument."
                )
            other_source = await self._resolve_aggregate_projection_source(arg_text, await self._get_row_fanout_spec(ast))
            if not other_source or self._aggregate_source_key(other_source) != source_key:
                return await self._build_independent_aggregate_stages(ast, aggregate_columns)

        aggregate_values_field = "__aggregate_values"
        group_stage = {"$group": {"_id": None}}
        value_ref = f"${aggregate_values_field}"
        for aggregate in value_aggregates:
            group_stage["$group"][aggregate["alias"]] = (
                {"$addToSet": value_ref} if aggregate.get("distinct")
                else self._build_group_accumulator(aggregate["function_name"], value_ref)
            )

        return [
            {
                "$addFields": {
                    aggregate_values_field: self._build_aggregate_values_array_expr(source),
                }
            },
            {"$unwind": f"${aggregate_values_field}"},
            group_stage,
            {
                "$project": {
                    "_id": 0,
                    **{a["alias"]: {"$size": "$" + a["alias"]} if a.get("distinct") else 1 for a in value_aggregates},
                }
            },
        ]

    async def build_mixed_aggregate_stages(
        self,
        ast: Dict[str, Any],
        projected_fields: List[str],
        project_stage: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        aggregate_columns = self._parse_aggregate_columns(ast)
        if not aggregate_columns or not projected_fields:
            return []
        if not self._has_non_aggregate_projection(ast):
            return []

        group_id = {field: f"${field}" for field in projected_fields if field != "_id"}
        if not group_id:
            return []

        fanout = await self._get_row_fanout_spec(ast)
        if (fanout or {}).get("mode") == "bindings" or any(aggregate["function_name"] != "COUNT" for aggregate in aggregate_columns):
            return await self._build_independent_aggregate_stages(ast, aggregate_columns, project_stage, group_id)

        group_stage = {"$group": {"_id": group_id}}
        for index, aggregate in enumerate(aggregate_columns):
            if self._is_row_count_aggregate(aggregate):
                group_stage["$group"][aggregate["alias"]] = {"$sum": 1}
                continue
            arg_text = str(aggregate.get("arg_text") or "").strip()
            if "/" not in arg_text:
                raise NotImplementedError("COUNT requires a full AQL path argument.")
            source = await self._resolve_aggregate_projection_source(arg_text, await self._get_row_fanout_spec(ast))
            if not source:
                raise NotImplementedError("Unable to resolve COUNT source path.")
            hidden_field = f"__aggregate_count_{index}"
            values = self._build_aggregate_values_array_expr(source)
            project_stage["$project"][hidden_field] = values if aggregate.get("distinct") else {"$size": values}
            group_stage["$group"][aggregate["alias"]] = {
                "$push" if aggregate.get("distinct") else "$sum": f"${hidden_field}"
            }

        project_stage = {
            "$project": {
                "_id": 0,
                **{field: f"$_id.{field}" for field in group_id},
                **{a["alias"]: {"$size": {"$reduce": {
                    "input": "$" + a["alias"], "initialValue": [],
                    "in": {"$setUnion": ["$$value", "$$this"]},
                }}} if a.get("distinct") else 1 for a in aggregate_columns},
            }
        }
        return [group_stage, project_stage]

    def build_distinct_stages(self, ast: Dict[str, Any], projected_fields: List[str]) -> List[Dict[str, Any]]:
        """
        Constructs the $group and $replaceRoot stages for DISTINCT queries.
        
        DISTINCT in AQL removes duplicate rows from the result set. In MongoDB,
        this is implemented using:
        1. $group stage: Groups documents by all projected fields (compound _id)
        2. $replaceRoot stage: Flattens the grouped _id back to a normal document
        
        Args:
            ast: The parsed AQL AST
            projected_fields: List of field names that are being projected (output columns)
            
        Returns:
            List[Dict[str, Any]]: List containing $group and $replaceRoot stages,
                                  or empty list if DISTINCT is not requested
        """
        select_clause = ast.get("select", {})
        is_distinct = select_clause.get("distinct", False)
        
        if not is_distinct:
            return []
        
        if not projected_fields:
            return []
        
        # Build the compound _id for $group using all projected fields
        # This ensures we group by all columns to find unique combinations
        group_id = {}
        for field in projected_fields:
            if field != "_id":  # Skip _id as it's handled separately
                # Use the field name as key and reference the projected field value
                group_id[field] = f"${field}"
        
        if not group_id:
            return []
        
        # Build the $group stage
        group_stage = {
            "$group": {
                "_id": group_id
            }
        }
        
        # Build the $replaceRoot stage to flatten the _id back to document fields
        # This converts {_id: {field1: val1, field2: val2}} to {field1: val1, field2: val2}
        replace_root_stage = {
            "$replaceRoot": {
                "newRoot": "$_id"
            }
        }
        
        return [group_stage, replace_root_stage]

    def get_projected_field_names(self, ast: Dict[str, Any]) -> List[str]:
        """
        Extracts the list of field names that will be in the projection output.
        Used for building DISTINCT stages.
        
        Args:
            ast: The parsed AQL AST
            
        Returns:
            List[str]: List of projected field names (aliases or generated names)
        """
        columns = ast.get("select", {}).get("columns", {})
        field_names = []
        
        for col_data in columns.values():
            alias = col_data.get("alias")
            value_spec = col_data.get("value", {})
            value_type = value_spec.get("type")

            if value_type == "aggregateFunctionCall":
                continue

            if alias:
                field_names.append(alias)
            elif value_type == "variable":
                # Variable reference - use variable name as field name
                var_name = value_spec.get("name", "")
                field_names.append(var_name.lstrip('$'))
            elif value_type == "functionCall":
                function = value_spec.get("function", {}) if isinstance(value_spec.get("function"), dict) else {}
                field_names.append(f"{str(function.get('name') or 'function').lower()}Result")
            elif value_spec.get("path"):
                # Path-based column - generate name from path
                aql_path = value_spec.get("path")
                path_parts = aql_path.split('/')
                if len(path_parts) >= 2:
                    field_names.append(f"{path_parts[0]}_{path_parts[1]}")
                else:
                    field_names.append(path_parts[-1])
        
        return field_names

    def _resolve_expression(self, expression: Dict[str, Any], context: str = "select") -> Any:
        """
        Resolves an expression (from LET or elsewhere) to its MongoDB representation.
        
        Args:
            expression: The expression dictionary from the AST
            context: The context where the expression is being resolved
        
        Returns:
            MongoDB expression or literal value
        """
        expr_type = expression.get("type")
        
        if expr_type == "literal":
            return expression.get("value")
        
        elif expr_type == "dataMatchPath":
            path = expression.get("path")
            if not path:
                return None
                
            # For dataMatchPath in LET context, we need to handle it differently
            # This is a simplified approach - in production, you'd want more sophisticated path resolution
            if "/" in path:
                parts = path.split("/")
                alias = parts[0]
                
                if alias == self.ehr_alias:
                    # EHR field mapping  
                    field_path = "/".join(parts[1:])
                    mapped_field = self.format_resolver.map_ehr_path_to_field(field_path)
                    return f"${mapped_field}"
                elif alias == self.composition_alias:
                    # For composition paths in LET, use array element access
                    field_path = "/".join(parts[1:])
                    data_path = f"{self.schema_config['data_field']}.{field_path.replace('/', '.')}"
                    
                    # Return a more complex expression to find the matching element
                    return {
                        "$let": {
                            "vars": {
                                "target_element": {
                                    "$first": {
                                        "$filter": {
                                            "input": f"${self.schema_config['composition_array']}",
                                            "as": "item",
                                            "cond": {
                                                "$regexMatch": {
                                                    "input": self._safe_string_expr(
                                                        f"$$item.{self.schema_config['path_field']}"
                                                    ),
                                                    "regex": ".*",
                                                }
                                            }
                                        }
                                    }
                                }
                            },
                            "in": f"$$target_element.{data_path}"
                        }
                    }
            
            return f"${path}"
        
        elif expr_type == "concat":
            # Handle string concatenation using $concat
            operands = expression.get("operands", [])
            resolved_operands = [self._resolve_expression(op, context) for op in operands]
            return {"$concat": resolved_operands}
        
        elif expr_type == "arithmetic":
            # Handle arithmetic operations
            operator = expression.get("operator")
            operands = expression.get("operands", [])
            resolved_operands = [self._resolve_expression(op, context) for op in operands]
            
            if operator == "+":
                return {"$add": resolved_operands}
            elif operator == "-":
                return {"$subtract": resolved_operands}
            elif operator == "*":
                return {"$multiply": resolved_operands}
            elif operator == "/":
                return {"$divide": resolved_operands}
        
        elif expr_type == "conditional":
            # Handle conditional expressions using $cond
            condition = expression.get("condition")
            true_value = self._resolve_expression(expression.get("trueValue"), context)
            false_value = self._resolve_expression(expression.get("falseValue"), context)
            
            # Convert condition to MongoDB expression
            mongo_condition = self._build_condition_expression(condition)
            
            return {
                "$cond": {
                    "if": mongo_condition,
                    "then": true_value,
                    "else": false_value
                }
            }
        
        elif expr_type == "function":
            # Handle function calls
            func_name = expression.get("name")
            if func_name == "CURRENT_YEAR":
                return {"$year": "$$NOW"}
            # Add more functions as needed
        
        # Default: return as is
        return expression

    def _build_condition_expression(self, condition: Dict[str, Any]) -> Dict[str, Any]:
        """
        Builds a MongoDB condition expression from an AST condition.
        """
        from .condition_processor import OPERATOR_MAP
        
        if "path" in condition:
            field = self.format_resolver.resolve_path_to_mongo_field(condition["path"])
            operator = condition.get("operator", "=")
            value = condition.get("value")
            
            if operator == "LIKE":
                regex_pattern = self._build_aql_like_pattern(value)
                return {"$regexMatch": {"input": field, "regex": regex_pattern, "options": "i"}}
            else:
                mongo_op = OPERATOR_MAP.get(operator, "$eq")
                return {mongo_op: [field, value]}
        
        return condition
