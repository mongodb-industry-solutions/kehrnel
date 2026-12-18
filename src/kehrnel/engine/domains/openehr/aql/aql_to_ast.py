# src/kehrnel/compatibility/aql_parser/aql_to_ast.py

"""
Python AQL to AST Parser
A comprehensive AQL parser that converts openEHR AQL queries into AST structures.
Ported from JavaScript implementation to maintain compatibility with existing pipelines.
"""

import re
import logging
from typing import Dict, List, Any, Optional, Union, Tuple
from dataclasses import dataclass

logger = logging.getLogger(__name__)


@dataclass
class ParseError(Exception):
    """Exception raised when AQL parsing fails"""
    message: str
    position: Optional[int] = None
    line: Optional[int] = None
    column: Optional[int] = None


class AQLToASTParser:
    """
    Main AQL to AST parser class.
    Converts AQL query strings into structured AST dictionaries.
    """
    
    def __init__(self, aql_query: str):
        self.aql_query = aql_query.strip()
        self.original_query = aql_query
        
    def parse(self) -> Dict[str, Any]:
        """
        Main parsing method that orchestrates the AQL to AST conversion.
        Returns a structured AST dictionary compatible with the existing pipeline.
        """
        try:
            # Clean and normalize the input
            cleaned_aql = self._clean_query(self.aql_query)
            
            # Extract main clauses
            clauses = self._extract_main_clauses(cleaned_aql)
            
            # Parse each clause
            result = {
                "select": self._parse_select_clause(clauses.get("select", "")),
                "from": {},
                "contains": None,
                "where": {},
                "orderBy": {},
                "limit": None,
                "offset": None
            }
            
            # Parse FROM and CONTAINS
            from_result = self._parse_from_and_contains(clauses.get("from", ""))
            result["from"] = from_result["from"]
            result["contains"] = from_result["contains"]
            
            # Parse WHERE
            if clauses.get("where"):
                result["where"] = self._parse_where_clause(clauses["where"])
            
            # Parse ORDER BY
            if clauses.get("orderBy"):
                result["orderBy"] = self._parse_order_by_clause(clauses["orderBy"])
            
            # Parse LIMIT/OFFSET
            if clauses.get("limit"):
                limit_offset = self._parse_limit_offset(clauses["limit"])
                result["limit"] = limit_offset["limit"]
                result["offset"] = limit_offset["offset"]
            
            logger.info(f"Successfully parsed AQL query into AST")
            return result
            
        except Exception as e:
            logger.error(f"Failed to parse AQL query: {str(e)}")
            raise ParseError(f"AQL parsing failed: {str(e)}")
    
    def _clean_query(self, aql: str) -> str:
        """Clean and normalize the AQL query string"""
        # Whitespace and '-- ' comments outside literals are insignificant.
        # Whitespace, keywords and comment markers *inside* strings are data.
        output, quote, escaped, index = [], None, False, 0
        while index < len(aql):
            char = aql[index]
            if quote:
                if char in "\r\n":
                    raise ParseError("Line breaks are not allowed in AQL string literals")
                output.append(char)
                if escaped:
                    escaped = False
                elif char == "\\":
                    escaped = True
                elif char == quote:
                    quote = None
            elif char in {"'", '"'}:
                quote = char
                output.append(char)
            elif aql.startswith("--", index) and (index + 2 == len(aql) or aql[index + 2].isspace()):
                while index < len(aql) and aql[index] not in "\r\n":
                    index += 1
                output.append(" ")
                continue
            elif char.isspace():
                if output and output[-1] != " ":
                    output.append(" ")
            else:
                output.append(char)
            index += 1
        if quote:
            raise ParseError("Unterminated AQL string literal")
        return "".join(output).strip()
    
    def _extract_main_clauses(self, aql: str) -> Dict[str, str]:
        """Extract main AQL clauses (SELECT, FROM, WHERE, etc.)"""
        clauses = {
            "select": "",
            "from": "",
            "where": "",
            "orderBy": "",
            "limit": ""
        }
        
        names = [("SELECT", "select"), ("FROM", "from"), ("WHERE", "where"), ("ORDER BY", "orderBy"), ("LIMIT", "limit")]
        positions = [(self._find_top_level_keyword(aql, keyword), keyword, name) for keyword, name in names]
        present = [(position, keyword, name) for position, keyword, name in positions if position >= 0]
        if positions[0][0] != 0 or positions[1][0] < 0:
            raise ParseError("AQL requires SELECT followed by FROM")
        offset_index = self._find_top_level_keyword(aql, "OFFSET")
        if offset_index >= 0 and (positions[-1][0] < 0 or offset_index < positions[-1][0]):
            raise ParseError("OFFSET requires a preceding LIMIT")
        if present != sorted(present):
            raise ParseError("AQL clauses are out of order")
        for index, (position, keyword, name) in enumerate(present):
            end = present[index + 1][0] if index + 1 < len(present) else len(aql)
            clauses[name] = aql[position + len(keyword):end].strip()
            if not clauses[name]:
                raise ParseError(f"Empty {keyword} clause")
        
        return clauses
    
    def _parse_select_clause(self, select_text: str) -> Dict[str, Any]:
        """Parse the SELECT clause"""
        if not select_text:
            return {"distinct": False, "columns": {}}

        if re.match(r'^TOP\s+\d+\b', select_text, re.IGNORECASE):
            raise ValueError("Deprecated keyword 'TOP' not implemented. Use 'LIMIT'.")
        
        # Check for DISTINCT
        distinct = bool(re.match(r'^DISTINCT\s+', select_text, re.IGNORECASE))
        if distinct:
            select_text = re.sub(r'^DISTINCT\s+', '', select_text, count=1, flags=re.IGNORECASE)
        
        # Split columns by commas, respecting nested functions and parentheses
        columns = self._split_by_commas(select_text)
        
        result = {
            "distinct": distinct,
            "columns": {}
        }
        
        # Process each column
        for index, column in enumerate(columns):
            # Look for alias with AS keyword
            as_match = re.search(r'\s+AS\s+(\w+)$', column, re.IGNORECASE)
            
            if as_match:
                alias = as_match.group(1)
                path = column[:as_match.start()].strip()
            else:
                alias = None
                path = column.strip()
            
            # Parse column value
            value = self._parse_column_value(path)
            
            # Build column object - only include alias if it exists (matches JavaScript parser)
            column_obj = {"value": value}
            if alias is not None:
                column_obj["alias"] = alias
            
            result["columns"][str(index)] = column_obj
        
        return result
    
    def _parse_column_value(self, text: str) -> Dict[str, Any]:
        """Parse a column value (path, function call, etc.)"""
        text = text.strip()
        if re.fullmatch(r"\$[A-Za-z_][A-Za-z0-9_]*", text):
            return {"type": "parameter", "name": text[1:]}
        
        # Check if it's an aggregate function
        agg_func_match = re.match(r'^(COUNT|MIN|MAX|AVG|SUM)\s*\((.*)\)$', text, re.IGNORECASE)
        if agg_func_match:
            return {
                "type": "aggregateFunctionCall",
                "path": text,
                "function": {
                    "name": agg_func_match.group(1).upper(),
                    "args": agg_func_match.group(2).strip()
                }
            }
        
        # Check if it's a function call
        func_match = re.match(r'^(\w+)\s*\((.*)\)$', text, re.IGNORECASE)
        if func_match and not agg_func_match:
            return {
                "type": "functionCall",
                "path": text,
                "function": {
                    "name": func_match.group(1),
                    "args": func_match.group(2).strip(),
                    "arguments": [self._parse_column_value(arg) for arg in self._split_by_commas(func_match.group(2), strict=True)],
                }
            }
        
        # If it's a literal (starts with number or quote)
        if text.startswith(("'", '"')) or text.lower() in {"true", "false", "null"} or re.fullmatch(r"[+-]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?", text):
            value = self._parse_set_literal(text)
            return {
                "type": "literal",
                "path": text,
                "value": value
            }
        
        # Default to data path
        return {
            "type": "dataMatchPath",
            "path": text
        }
    
    def _parse_from_and_contains(self, from_text: str) -> Dict[str, Any]:
        """Parse FROM clause and extract CONTAINS structures"""
        if not from_text:
            return {"from": {}, "contains": None}

        contains_index = self._find_top_level_keyword(from_text, 'CONTAINS')
        if contains_index == -1:
            return {"from": self._parse_rm_type(from_text), "contains": None}

        before_contains, after_contains, contains_negated = self._split_contains_edge(from_text, contains_index)
        if contains_negated:
            raise ValueError("NOT CONTAINS directly after FROM is not supported yet.")

        main_from = self._parse_rm_type(before_contains)
        contains_structure = self._parse_contains_expression(after_contains)
        return {"from": main_from, "contains": contains_structure}

    def _split_contains_edge(self, text: str, contains_index: int) -> Tuple[str, str, bool]:
        """Split an expression around CONTAINS and detect a preceding NOT edge modifier."""
        before_contains = text[:contains_index].strip()
        after_contains = text[contains_index + 8:].strip()

        negated = False
        not_match = re.search(r'(?i)\bNOT\s*$', before_contains)
        if not_match:
            negated = True
            before_contains = before_contains[:not_match.start()].rstrip()

        return before_contains, after_contains, negated
    
    def _split_by_top_level_contains(self, text: str) -> List[str]:
        """Split a FROM clause by top-level CONTAINS"""
        parts = []
        remainder = text.strip()
        
        while remainder:
            contains_index = self._find_top_level_keyword(remainder, 'CONTAINS')
            
            if contains_index == -1:
                # No more CONTAINS
                parts.append(remainder)
                break
            
            # Add the part before CONTAINS
            parts.append(remainder[:contains_index].strip())
            
            # Move to after CONTAINS
            remainder = remainder[contains_index + 8:].strip()
        
        return parts
    
    def _build_nested_contains_structure(self, parts: List[str]) -> Optional[Dict[str, Any]]:
        """Build a nested CONTAINS structure from parts"""
        if not parts:
            return None
        
        # Process the first part
        first_part = parts[0]
        
        # Check if this part has a nested CONTAINS within it
        nested_contains_index = self._find_top_level_keyword(first_part, 'CONTAINS')
        
        if nested_contains_index != -1:
            # This part has a nested CONTAINS
            before_contains = first_part[:nested_contains_index].strip()
            after_contains = first_part[nested_contains_index + 8:].strip()
            
            # Parse the part before CONTAINS
            containing_node = self._parse_contains_expression(before_contains)
            
            # Parse the part after CONTAINS
            contained_node = self._parse_contains_expression(after_contains)
            
            # Create the nested structure
            containing_node["contains"] = contained_node
            
            # If there are more top-level CONTAINS parts, process them
            if len(parts) > 1:
                next_contains = self._build_nested_contains_structure(parts[1:])
                if next_contains:
                    containing_node["contains"] = next_contains
            
            return containing_node
        
        # Check for AND/OR expressions
        and_index = self._find_top_level_keyword(first_part, 'AND')
        or_index = self._find_top_level_keyword(first_part, 'OR')
        
        if and_index != -1 or or_index != -1:
            # This is a compound AND/OR expression
            op_index = min([i for i in [and_index, or_index] if i != -1])
            
            operator = first_part[op_index:op_index + 3].upper().strip()
            left_expr = first_part[:op_index].strip()
            right_expr = first_part[op_index + 3:].strip()
            
            # Parse both sides of the AND/OR
            left_node = self._parse_contains_expression(left_expr)
            right_node = self._parse_contains_expression(right_expr)
            
            # Create the AND/OR structure
            result = {
                "operator": operator,
                "children": {
                    "0": left_node,
                    "1": right_node
                }
            }
            
            # If there are more parts, add them
            if len(parts) > 1:
                next_contains = self._build_nested_contains_structure(parts[1:])
                if next_contains:
                    result["contains"] = next_contains
            
            return result
        
        # Simple expression without nested CONTAINS or AND/OR
        node = self._parse_contains_expression(first_part)
        
        # If there are more parts, process them
        if len(parts) > 1:
            next_contains = self._build_nested_contains_structure(parts[1:])
            if next_contains:
                node["contains"] = next_contains
        
        return node
    
    def _parse_contains_expression(self, expr: str) -> Dict[str, Any]:
        """Parse a CONTAINS expression"""
        expr = expr.strip()
        
        if self._has_outer_parentheses(expr):
            return self._parse_contains_expression(expr[1:-1].strip())
        
        # Check for AND/OR expressions
        and_index = self._find_top_level_keyword(expr, 'AND')
        or_index = self._find_top_level_keyword(expr, 'OR')

        # CONTAINS introduces a complete child expression. Boolean operands
        # below that edge share its parent; parenthesized chains can be peers.
        contains_index = self._find_top_level_keyword(expr, 'CONTAINS')
        boolean_indices = [i for i in (and_index, or_index) if i != -1]
        if contains_index != -1 and (not boolean_indices or contains_index < min(boolean_indices)):
            before, after, negated = self._split_contains_edge(expr, contains_index)
            node = self._parse_rm_type(before)
            node["contains"] = self._parse_contains_expression(after)
            if negated:
                node["containsNegated"] = True
            return node
        
        if and_index != -1 or or_index != -1:
            # This is a compound expression
            op_index = or_index if or_index != -1 else and_index
            
            operator = "OR" if or_index != -1 else "AND"
            left_expr = expr[:op_index].strip()
            right_expr = expr[op_index + len(operator):].strip()
            
            # Regular AND/OR
            return {
                "operator": operator,
                "children": {
                    "0": self._parse_contains_expression(left_expr),
                    "1": self._parse_contains_expression(right_expr)
                }
            }
        
        # Simple RM type expression
        return self._parse_rm_type(expr)
    
    def _parse_rm_type(self, text: str) -> Dict[str, Any]:
        """Parse a Resource Model type expression (e.g., "EHR e[ehr_id/value='123']")"""
        text = text.strip()
        
        # Improved regex pattern to handle alias and bracket content correctly
        # Makes alias optional and handles spacing better
        regex = r'([A-Z_]+)(?:\s+([a-zA-Z0-9_]+))?\s*(?:\[(.*)\])?'
        match = re.fullmatch(regex, text, re.DOTALL)
        
        if not match:
            raise ParseError("Invalid FROM/CONTAINS class expression")
        
        rm_type = match.group(1)
        alias = match.group(2) or ""
        bracket_content = match.group(3) if match.group(3) else None
        
        predicate = None
        if bracket_content:
            predicate = self._parse_predicate(bracket_content)
        
        return {"rmType": rm_type, "alias": alias, "predicate": predicate}
    
    def _parse_predicate(self, text: str) -> Dict[str, Any]:
        """Preserve the entire bracket predicate, including node constraints."""
        text = text.strip()
        # OR has lower precedence than AND; delimiters inside names are literal.
        for operator in ("OR", "AND"):
            index = self._find_top_level_keyword(text, operator, term_labels=True)
            if index != -1:
                return {"operator": operator, "conditions": {
                    "0": self._parse_predicate(text[:index]),
                    "1": self._parse_predicate(text[index + len(operator):]),
                }}
        if self._has_outer_parentheses(text):
            return self._parse_predicate(text[1:-1])

        parts = self._split_by_commas(text, term_labels=True)
        identifier = r"(?:openEHR-[A-Za-z0-9_.-]+|at[0-9]+(?:\.[0-9]+)*)"
        if len(parts) == 2 and re.fullmatch(identifier, parts[0]):
            name = parts[1]
            if name.startswith(("'", '"', "$")):
                constraint = self._parse_predicate("name/value=" + name)
            else:
                term = re.fullmatch(r"([A-Za-z0-9_.()\-]+)::([^|\s]+)(?:\|[^|]*\|)?", name)
                local = re.fullmatch(r"at[0-9]+(?:\.[0-9]+)*", name)
                if not term and not local:
                    raise ParseError("Unsupported coded-name predicate")
                terminology, code = term.groups() if term else ("local", name)
                constraint = {"operator": "AND", "conditions": {
                    "0": {"path": "name/defining_code/code_string", "operator": "=", "value": code},
                    "1": {"path": "name/defining_code/terminology_id/value", "operator": "=", "value": terminology},
                }}
            return {"operator": "AND", "conditions": {
                "0": self._parse_predicate(parts[0]), "1": constraint,
            }}
        if re.fullmatch(identifier, text):
            return {"path": "archetype_node_id", "operator": "=", "value": text}
        comparison = re.fullmatch(r"([A-Za-z_][A-Za-z0-9_/]*)\s*(>=|<=|!=|<>|=|>|<)\s*(.+)", text, re.DOTALL)
        if comparison:
            path, operator, raw = comparison.groups()
            raw = raw.strip()
            if re.fullmatch(r"\$[A-Za-z_][A-Za-z0-9_]*", raw):
                value = raw
            else:
                # Decode quoted strings once, retaining numeric-looking codes.
                if raw.startswith(("'", '"')):
                    import ast as python_ast
                    if not re.fullmatch(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"", raw, re.DOTALL):
                        raise ParseError("Expected one quoted predicate value")
                    try:
                        value = python_ast.literal_eval(raw)
                    except (SyntaxError, ValueError):
                        raise ParseError("Invalid quoted predicate value") from None
                    if not isinstance(value, str):
                        raise ParseError("Expected a string predicate value")
                elif path == "archetype_node_id" and re.fullmatch(identifier, raw):
                    value = raw
                else:
                    value = self._parse_set_literal(raw)
            return {"path": path, "operator": operator, "value": value,
                    **({"valueIsLiteral": True} if raw.startswith(("'", '"')) and isinstance(value, str) and value.startswith("$") else {})}
        # Keep version keywords visible to the strategy's admission checks.
        return {"path": text, "operator": None, "value": None}
    
    def _parse_where_clause(self, where_text: str) -> Dict[str, Any]:
        """Parse the WHERE clause"""
        if not where_text:
            return {}
        
        # Parse the WHERE conditions into a structured format
        conditions = self._parse_where_conditions(where_text)
        
        return conditions
    
    def _parse_where_conditions(self, text: str) -> Dict[str, Any]:
        """Parse WHERE conditions recursively"""
        text = text.strip()
        
        # Try to find top-level AND or OR
        and_index = self._find_top_level_keyword(text, 'AND')
        or_index = self._find_top_level_keyword(text, 'OR')
        
        if and_index != -1 or or_index != -1:
            # Compound condition with AND/OR
            op_index = or_index if or_index != -1 else and_index
            
            operator = "OR" if or_index != -1 else "AND"
            left_expr = text[:op_index].strip()
            right_expr = text[op_index + len(operator):].strip()
            
            # Parse both sides recursively
            left_condition = self._parse_where_conditions(left_expr)
            right_condition = self._parse_where_conditions(right_expr)
            
            return {
                "operator": operator,
                "conditions": {
                    "0": left_condition,
                    "1": right_condition
                }
            }
        
        # If it's a parenthesized expression
        if self._has_outer_parentheses(text):
            return self._parse_where_conditions(text[1:-1].strip())

        # NOT binds more tightly than AND/OR; retain the existing NOT EXISTS
        # node so the public compatibility gate continues to recognise it.
        if re.match(r'^NOT\b', text, re.IGNORECASE) and not re.match(r'^NOT\s+EXISTS\s+', text, re.IGNORECASE):
            operand = re.sub(r'^NOT\b', '', text, count=1, flags=re.IGNORECASE).strip()
            if not operand:
                raise ParseError("NOT requires an expression")
            return {"operator": "NOT", "conditions": {"0": self._parse_where_conditions(operand)}}
        
        # Parse a single condition
        return self._parse_single_condition(text)
    
    def _parse_single_condition(self, text: str) -> Dict[str, Any]:
        """Parse a single WHERE condition"""
        text = text.strip()
        
        # EXISTS
        if re.match(r'^EXISTS\s+', text, re.IGNORECASE):
            path = re.sub(r'^EXISTS\s+', '', text, flags=re.IGNORECASE).strip()
            return {
                "path": path,
                "operator": "EXISTS",
                "value": None
            }
        
        # NOT EXISTS
        if re.match(r'^NOT\s+EXISTS\s+', text, re.IGNORECASE):
            path = re.sub(r'^NOT\s+EXISTS\s+', '', text, flags=re.IGNORECASE).strip()
            return {
                "path": path,
                "operator": "NOT EXISTS",
                "value": None
            }
        
        # MATCHES with array
        matches_index = self._find_top_level_keyword(text, "MATCHES")
        matches_match = re.fullmatch(r'\{(.*)\}', text[matches_index + 7:].strip()) if matches_index != -1 else None
        if matches_match:
            path = text[:matches_index].strip()
            
            # Parse the comma-separated values, handling quotes
            values_text = matches_match.group(1)
            value_array = self._split_by_commas(values_text)
            value_array = [self._parse_set_literal(v.strip()) for v in value_array]
            
            # Convert to object with numeric keys
            value_obj = {str(i): v for i, v in enumerate(value_array)}
            
            return {
                "path": path,
                "operator": "MATCHES",
                "value": value_obj
            }
        
        # LIKE operator
        like_index = self._find_top_level_keyword(text, "LIKE")
        if like_index != -1:
            path = text[:like_index].strip()
            raw_value = text[like_index + 4:].strip()
            is_quoted = len(raw_value) >= 2 and raw_value[0] in {"'", '"'} and raw_value[-1] == raw_value[0]
            value = raw_value[1:-1] if is_quoted else raw_value
            
            return {
                "path": path,
                "operator": "LIKE",
                "value": value,
                **({"valueIsLiteral": True} if is_quoted and value.startswith("$") else {}),
            }
        
        # Standard comparison operators (=, !=, >, <, >=, <=)
        comparison_match = self._split_comparison(text)
        if comparison_match:
            path, operator, raw_value = comparison_match
            
            # Check if the original value was quoted
            is_quoted = (raw_value.startswith("'") and raw_value.endswith("'")) or \
                       (raw_value.startswith('"') and raw_value.endswith('"'))
            
            # Remove quotes if present
            value = self._parse_set_literal(raw_value) if is_quoted else raw_value
            value_operand: Any = value
            
            # Only attempt numeric conversion for unquoted values
            # Quoted values should always be preserved as strings to maintain
            # leading zeros and other string semantics (e.g., '01817273', '007')
            if not is_quoted:
                if re.fullmatch(r"[A-Za-z_]\w*\s*\(.*\)", value, re.DOTALL):
                    value_operand = self._parse_column_value(value)
                elif value.lower() in {"true", "false", "null"}:
                    value_operand = self._parse_set_literal(value)
                elif self._looks_like_data_path(value):
                    value_operand = {
                        "type": "dataMatchPath",
                        "path": value,
                    }
                else:
                    if re.fullmatch(r"[+-]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?", value):
                        value_operand = self._parse_set_literal(value)
            
            return {
                "path": path,
                "operator": operator,
                "value": value_operand,
                **({"expression": self._parse_column_value(path)} if re.fullmatch(r"[A-Za-z_]\w*\s*\(.*\)", path, re.DOTALL) else {}),
                **({"valueIsLiteral": True} if is_quoted and value.startswith("$") else {}),
            }
        
        # If no pattern matched, return the raw condition
        return {"raw": text}

    @staticmethod
    def _parse_set_literal(value):
        if len(value) >= 2 and value[0] in {"'", '"'} and value[-1] == value[0]:
            import ast as python_ast
            try:
                return python_ast.literal_eval(value)
            except (ValueError, SyntaxError):
                raise ParseError("Invalid quoted AQL literal") from None
        if value.lower() in {"true", "false"}:
            return value.lower() == "true"
        if value.lower() == "null":
            return None
        try:
            import math
            result = float(value) if any(c in value.lower() for c in ".e") else int(value)
            if (isinstance(result, int) and not -(2**63) <= result < 2**63) or (isinstance(result, float) and not math.isfinite(result)):
                raise ParseError("Numeric literal exceeds supported BSON range")
            return result
        except ValueError:
            raise ParseError("MATCHES requires literal set members")

    @staticmethod
    def _split_comparison(text):
        depth, quote, escaped = 0, None, False
        for index, char in enumerate(text):
            if quote:
                if escaped:
                    escaped = False
                elif char == "\\":
                    escaped = True
                elif char == quote:
                    quote = None
            elif char in {"'", '"'}:
                quote = char
            elif char in "([{":
                depth += 1
            elif char in ")]}" and depth:
                depth -= 1
            elif depth == 0 and char in "=!<>":
                operator = next((op for op in (">=", "<=", "!=", "<>", "=", ">", "<") if text.startswith(op, index)), None)
                if operator:
                    return text[:index].strip(), operator, text[index + len(operator):].strip()
        return None

    def _looks_like_data_path(self, value: Any) -> bool:
        """Return true for unquoted RHS operands that look like AQL identified paths."""
        if not isinstance(value, str):
            return False
        candidate = value.strip()
        if "/" not in candidate or re.search(r"\s", candidate):
            return False
        if candidate.startswith("$"):
            return False
        first, _sep, rest = candidate.partition("/")
        return bool(first and rest and re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", first))
    
    def _parse_order_by_clause(self, order_by_text: str) -> Dict[str, Any]:
        """Parse the ORDER BY clause"""
        if not order_by_text:
            return {}
        
        # Split by commas, respecting functions and parentheses
        parts = self._split_by_commas(order_by_text)
        result = {}
        
        for index, part in enumerate(parts):
            part = part.strip()
            
            # Check for direction (ASC/DESC)
            direction = "ASC"
            direction_match = re.search(r'\s+(ASC|ASCENDING|DESC|DESCENDING)$', part, re.IGNORECASE)
            
            if direction_match:
                direction_text = direction_match.group(1).upper()
                direction = "ASC" if direction_text.startswith("ASC") else "DESC"
                path = part[:direction_match.start()].strip()
            else:
                path = part
            
            result[str(index)] = {
                "path": path,
                "direction": direction
            }
        
        return result
    
    def _parse_limit_offset(self, limit_text: str) -> Dict[str, Optional[int]]:
        """Parse LIMIT and OFFSET clauses"""
        if not limit_text:
            return {"limit": None, "offset": None}
        
        integer_or_parameter = r"(?:[0-9]+|\$[A-Za-z_][A-Za-z0-9_]*)"
        match = re.fullmatch(rf"({integer_or_parameter})(?:\s+OFFSET\s+({integer_or_parameter}))?", limit_text, flags=re.IGNORECASE)
        if not match:
            raise ParseError("LIMIT/OFFSET require integer literals or parameters")
        result = {}
        for name, raw in zip(("limit", "offset"), match.groups()):
            if raw is None:
                result[name] = None
            elif raw.startswith("$"):
                result[name] = {"type": "parameter", "name": raw[1:]}
            else:
                value = int(raw)
                if not (1 if name == "limit" else 0) <= value < 2**63:
                    raise ParseError(f"Invalid {name.upper()} integer")
                result[name] = value
        return result
    
    # Helper methods
    
    def _find_top_level_keyword(self, text: str, keyword: str, *, term_labels: bool = False) -> int:
        """Find a top-level keyword in text, respecting nested delimiters."""
        depth = 0
        in_single = False
        in_double = False
        escaped = False
        in_term_label = False
        upper_text = text.upper()
        keyword_length = len(keyword)
        
        for i in range(len(text) - keyword_length + 1):
            char = text[i]
            if term_labels and not (in_single or in_double) and char == "|":
                in_term_label = not in_term_label
                continue
            if in_term_label:
                continue
            if escaped:
                escaped = False
                continue
            if (in_single or in_double) and char == "\\":
                escaped = True
                continue
            if char == "'" and not in_double:
                in_single = not in_single
            elif char == '"' and not in_single:
                in_double = not in_double

            if in_single or in_double:
                continue

            if char in '([{':
                depth += 1
            elif char in ')]}' and depth > 0:
                depth -= 1
            
            if depth == 0 and upper_text[i:i + keyword_length] == keyword:
                # Check word boundaries
                # A keyword inside an identifier, parameter or RM path is data.
                if (i == 0 or not (text[i-1].isalnum() or text[i-1] in "_/$")) and \
                   (i + keyword_length >= len(text) or not (text[i + keyword_length].isalnum() or text[i + keyword_length] in "_/")):
                    return i
        
        return -1
    
    def _split_by_commas(self, text: str, *, term_labels: bool = False, strict: bool = False) -> List[str]:
        """Split a string by commas, respecting nested parentheses and brackets"""
        result = []
        current = ""
        depth = 0
        in_single = False
        in_double = False
        escaped = False
        in_term_label = False
        
        for char in text:
            if term_labels and not (in_single or in_double) and char == "|":
                current += char
                in_term_label = not in_term_label
                continue
            if in_term_label:
                current += char
                continue
            if escaped:
                current += char
                escaped = False
                continue
            if (in_single or in_double) and char == "\\":
                current += char
                escaped = True
                continue
            if char == "'" and not in_double:
                in_single = not in_single
            elif char == '"' and not in_single:
                in_double = not in_double

            if not in_single and not in_double and char in '([{':
                depth += 1
            elif not in_single and not in_double and char in ')]}':
                depth -= 1
                if strict and depth < 0:
                    raise ValueError("Malformed function arguments")
            
            if char == ',' and depth == 0 and not in_single and not in_double:
                if current.strip():
                    result.append(current.strip())
                elif strict:
                    raise ValueError("Malformed function arguments")
                current = ""
            else:
                current += char
        
        if current.strip():
            result.append(current.strip())
        elif strict and result:
            raise ValueError("Malformed function arguments")
        if strict and (depth or in_single or in_double):
            raise ValueError("Malformed function arguments")
        
        return result
    
    def _has_outer_parentheses(self, text: str) -> bool:
        """Whether one matching pair encloses the whole expression."""
        if not text.startswith("(") or not text.endswith(")"):
            return False
        depth, quote, escaped = 0, None, False
        for index, char in enumerate(text):
            if escaped:
                escaped = False
            elif quote:
                if char == "\\":
                    escaped = True
                elif char == quote:
                    quote = None
            elif char in {"'", '"'}:
                quote = char
            elif char == "(":
                depth += 1
            elif char == ")":
                depth -= 1
                if depth == 0:
                    return index == len(text) - 1
        return False

    def _is_balanced(self, text: str) -> bool:
        """Check if a string has balanced parentheses"""
        depth = 0
        quote = None
        escaped = False
        for char in text:
            if escaped:
                escaped = False
                continue
            if quote:
                if char == "\\":
                    escaped = True
                elif char == quote:
                    quote = None
                continue
            if char in {"'", '"'}:
                quote = char
                continue
            if char == '(':
                depth += 1
            elif char == ')':
                depth -= 1
                if depth < 0:
                    return False
        
        return depth == 0 and quote is None


def parse_aql_to_ast(aql_query: str) -> Dict[str, Any]:
    """
    Main function to parse AQL query string into AST structure.
    
    Args:
        aql_query: The AQL query string to parse
        
    Returns:
        Dict containing the AST structure
        
    Raises:
        ParseError: If parsing fails
    """
    parser = AQLToASTParser(aql_query)
    return parser.parse()


# Validation functions

def validate_ast_structure(ast: Dict[str, Any]) -> bool:
    """
    Validate that the AST has the expected structure for the pipeline.
    
    Args:
        ast: The AST dictionary to validate
        
    Returns:
        True if valid, False otherwise
    """
    required_keys = ["select", "from", "contains", "where", "orderBy", "limit", "offset"]
    
    for key in required_keys:
        if key not in ast:
            logger.error(f"Missing required AST key: {key}")
            return False
    
    # Validate select structure
    if not isinstance(ast["select"], dict) or "columns" not in ast["select"]:
        logger.error("Invalid select structure in AST")
        return False
    
    # Validate from structure
    if not isinstance(ast["from"], dict):
        logger.error("Invalid from structure in AST")
        return False
    
    return True


def get_sample_ast() -> Dict[str, Any]:
    """
    Returns a sample AST structure for testing purposes.
    """
    return {
        "select": {
            "distinct": False,
            "columns": {
                "0": {
                    "value": {
                        "type": "dataMatchPath",
                        "path": "c/context/start_time/value"
                    },
                    "alias": "start_time"
                }
            }
        },
        "from": {
            "rmType": "EHR",
            "alias": "e",
            "predicate": None
        },
        "contains": {
            "rmType": "COMPOSITION",
            "alias": "c",
            "predicate": {
                "path": "archetype_node_id",
                "operator": "=",
                "value": "openEHR-EHR-COMPOSITION.test.v0"
            }
        },
        "where": {
            "path": "e/ehr_id/value",
            "operator": "=",
            "value": "test-ehr-id"
        },
        "orderBy": {
            "0": {
                "path": "c/context/start_time/value",
                "direction": "DESC"
            }
        },
        "limit": 10,
        "offset": None
    }
