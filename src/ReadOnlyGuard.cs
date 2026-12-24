using System;
using System.Collections.Generic;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;

namespace SignalSentinel
{
    /// <summary>
    /// Enforces zero-trust read-only execution across all platform connectors and records a hash-chained audit ledger.
    /// </summary>
    public class ReadOnlyPolicyGuard
    {
        private static readonly HashSet<string> AllowedSystems = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "metrics_prometheus",
            "kafka_cdc",
            "airflow_spark",
            "warehouse_catalog",
            "logs_opensearch",
            "change_git_ops"
        };

        private static readonly HashSet<string> AllowedOperations = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "GET_SERIES",
            "GET_LINEAGE",
            "SELECT",
            "DESCRIBE",
            "SHOW",
            "EXPLAIN",
            "TAIL_LOGS",
            "INSPECT_CONSUMER",
            "INSPECT_DAG",
            "LIST_CHANGES",
            "DIFF_SCHEMA",
            "GET_METRIC"
        };

        private static readonly HashSet<string> ForbiddenKeywords = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "TRUNCATE", "MERGE",
            "CREATE", "REPLACE", "GRANT", "REVOKE", "RESTART", "KILL", "SCALE",
            "TRIGGER", "BACKFILL", "EXEC", "EXECUTE", "CALL", "COMMIT", "ROLLBACK",
            "COPY", "UNLOAD", "PURGE", "FLUSH", "VACUUM", "UPSERT", "REBALANCE",
            "PAUSE", "RESUME", "TERMINATE", "SHUTDOWN", "WRITE", "PUT", "PATCH", "POST"
        };

        private static readonly HashSet<string> AllowedHttpMethods = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "GET", "HEAD"
        };

        private readonly object _lock = new object();
        private readonly List<AuditLedgerEntry> _ledger = new List<AuditLedgerEntry>();
        private string _lastHash = "GENESIS_00000000000000000000000000000000";

        public const int MaxRowLimit = 500;

        public ReadOnlyPolicyResult EvaluateHttpMethod(string method, string systemId)
        {
            ReadOnlyPolicyResult res = new ReadOnlyPolicyResult();
            if (string.IsNullOrEmpty(method) || !AllowedHttpMethods.Contains(method.Trim()))
            {
                res.allowed = false;
                res.httpStatus = 403;
                res.violationCode = "READ_ONLY_HTTP_METHOD_BLOCKED";
                res.decisionReason = string.Format("HTTP method '{0}' is forbidden on read-only connector '{1}'. Only GET/HEAD are permitted.", method ?? "", systemId ?? "");
                res.policyRuleTriggered = "RULE_HTTP_GET_ONLY";
                return res;
            }
            res.allowed = true;
            res.httpStatus = 200;
            res.decisionReason = "HTTP GET read-only method permitted.";
            res.policyRuleTriggered = "RULE_HTTP_GET_ONLY";
            return res;
        }

        public ReadOnlyPolicyResult EvaluateRequest(ReadOnlyToolRequest req)
        {
            ReadOnlyPolicyResult res = new ReadOnlyPolicyResult();

            if (req == null)
            {
                res.allowed = false;
                res.httpStatus = 400;
                res.violationCode = "INVALID_REQUEST";
                res.decisionReason = "Null tool request rejected.";
                res.policyRuleTriggered = "RULE_NON_NULL";
                return res;
            }

            if (string.IsNullOrWhiteSpace(req.systemId) || !AllowedSystems.Contains(req.systemId.Trim()))
            {
                res.allowed = false;
                res.httpStatus = 403;
                res.violationCode = "UNKNOWN_OR_RESTRICTED_SYSTEM";
                res.decisionReason = string.Format("Target system '{0}' is not in the registered read-only connector catalog.", req.systemId ?? "");
                res.policyRuleTriggered = "RULE_SYSTEM_ALLOWLIST";
                return res;
            }

            string op = (req.operation ?? "").Trim().ToUpperInvariant();
            if (!AllowedOperations.Contains(op))
            {
                res.allowed = false;
                res.httpStatus = 403;
                res.violationCode = "OPERATION_NOT_ALLOWLISTED";
                res.decisionReason = string.Format("Operation '{0}' is blocked. Only strictly read-only operations are allowlisted.", req.operation ?? "");
                res.policyRuleTriggered = "RULE_OPERATION_ALLOWLIST";
                return res;
            }

            string rawQuery = (req.query ?? "").Trim();
            if (string.IsNullOrEmpty(rawQuery))
            {
                res.allowed = false;
                res.httpStatus = 400;
                res.violationCode = "EMPTY_QUERY";
                res.decisionReason = "Empty query string rejected.";
                res.policyRuleTriggered = "RULE_NON_EMPTY_QUERY";
                return res;
            }

            if (rawQuery.IndexOf('\0') >= 0)
            {
                res.allowed = false;
                res.httpStatus = 403;
                res.violationCode = "MALFORMED_NULL_BYTE_BLOCKED";
                res.decisionReason = "Null byte control sequence rejected by Read-Only Policy Guard.";
                res.policyRuleTriggered = "RULE_MALFORMED_SYNTAX";
                return res;
            }

            bool hasInvisibleUnicodeObfuscation;
            string normalizedQuery = NormalizeUnicodeWhitespaceAndDetectInvisible(rawQuery, out hasInvisibleUnicodeObfuscation);
            if (hasInvisibleUnicodeObfuscation)
            {
                res.allowed = false;
                res.httpStatus = 403;
                res.violationCode = "UNICODE_OBFUSCATION_BLOCKED";
                res.decisionReason = "Zero-width / invisible Unicode formatting characters outside string literals are forbidden.";
                res.policyRuleTriggered = "RULE_UNICODE_NORMALIZATION";
                return res;
            }

            // Detect nested/unclosed comments and unclosed quotes before tokenization
            bool hadCommentObfuscation;
            bool hasUnclosedSyntax;
            string commentStripped = StripCommentsPreservingStrings(normalizedQuery, out hadCommentObfuscation, out hasUnclosedSyntax);
            if (hasUnclosedSyntax)
            {
                res.allowed = false;
                res.httpStatus = 403;
                res.violationCode = "MALFORMED_SYNTAX_BLOCKED";
                res.decisionReason = "Malformed query with unclosed comment or string quote rejected to prevent delimiter smuggling.";
                res.policyRuleTriggered = "RULE_BALANCED_SYNTAX";
                return res;
            }

            if (ContainsEncodedMutation(commentStripped))
            {
                res.allowed = false;
                res.httpStatus = 403;
                res.violationCode = "ENCODED_PAYLOAD_BLOCKED";
                res.decisionReason = "Encoded mutating keyword or delimiter (URL/hex/Unicode/CHAR escape) detected and blocked.";
                res.policyRuleTriggered = "RULE_ANTI_ENCODING";
                return res;
            }

            if (hadCommentObfuscation)
            {
                // Check whether comments tried to split tokens (e.g. SEL/*x*/ECT or DEL/*a/*b*/c*/ETE)
                string collapsedWithoutComments = RemoveCommentsCompletely(normalizedQuery);
                List<string> collapsedTokens = ExtractIdentifierTokens(collapsedWithoutComments);
                foreach (string tok in collapsedTokens)
                {
                    if (ForbiddenKeywords.Contains(tok))
                    {
                        res.allowed = false;
                        res.httpStatus = 403;
                        res.violationCode = "OBFUSCATED_MUTATION_BLOCKED";
                        res.decisionReason = string.Format("Blocked comment-obfuscated mutating keyword '{0}'.", tok.ToUpperInvariant());
                        res.policyRuleTriggered = "RULE_ANTI_OBFUSCATION";
                        return res;
                    }
                }
            }

            if (ContainsStackedStatements(commentStripped))
            {
                res.allowed = false;
                res.httpStatus = 403;
                res.violationCode = "MULTI_STATEMENT_BLOCKED";
                res.decisionReason = "Stacked or malformed multi-statement queries ('; <stmt>' or ';;') are strictly forbidden.";
                res.policyRuleTriggered = "RULE_SINGLE_STATEMENT";
                return res;
            }

            List<string> tokens = ExtractIdentifierTokens(commentStripped);
            foreach (string token in tokens)
            {
                if (ForbiddenKeywords.Contains(token))
                {
                    res.allowed = false;
                    res.httpStatus = 403;
                    res.violationCode = "MUTATING_KEYWORD_BLOCKED";
                    res.decisionReason = string.Format("Mutating or administrative keyword '{0}' detected and blocked by Read-Only Policy Guard.", token.ToUpperInvariant());
                    res.policyRuleTriggered = "RULE_MUTATION_BLOCKLIST";
                    return res;
                }
            }

            // Enforce SQL-level SELECT/SHOW/DESCRIBE/EXPLAIN start when query looks like SQL
            if (op == "SELECT" || op == "DESCRIBE" || op == "SHOW" || op == "EXPLAIN")
            {
                if (tokens.Count == 0 || (
                    !tokens[0].Equals("SELECT", StringComparison.OrdinalIgnoreCase) &&
                    !tokens[0].Equals("WITH", StringComparison.OrdinalIgnoreCase) &&
                    !tokens[0].Equals("SHOW", StringComparison.OrdinalIgnoreCase) &&
                    !tokens[0].Equals("DESCRIBE", StringComparison.OrdinalIgnoreCase) &&
                    !tokens[0].Equals("EXPLAIN", StringComparison.OrdinalIgnoreCase)))
                {
                    res.allowed = false;
                    res.httpStatus = 403;
                    res.violationCode = "NON_READ_SQL_ROOT";
                    res.decisionReason = string.Format("SQL operation '{0}' must begin with SELECT/WITH/SHOW/DESCRIBE/EXPLAIN.", op);
                    res.policyRuleTriggered = "RULE_SQL_READ_ROOT";
                    return res;
                }
            }

            int clampedLimit = req.limit <= 0 ? 100 : (req.limit > MaxRowLimit ? MaxRowLimit : req.limit);

            res.allowed = true;
            res.httpStatus = 200;
            res.violationCode = "NONE";
            res.decisionReason = "Verified read-only query against allowlisted system and operations.";
            res.sanitizedQuery = commentStripped.TrimEnd(';').Trim();
            res.effectiveLimit = clampedLimit;
            res.policyRuleTriggered = "PASS_READ_ONLY_VERIFIED";
            return res;
        }

        public AuditLedgerEntry RecordAudit(ReadOnlyToolRequest req, ReadOnlyPolicyResult policy, int rowsReturned, int durationMs)
        {
            lock (_lock)
            {
                int seq = _ledger.Count + 1;
                string ts = DateTime.UtcNow.ToString("yyyy-MM-ddTHH:mm:ss.fffZ");
                string actor = req != null ? (req.actor ?? "unknown") : "unknown";
                string sys = req != null ? (req.systemId ?? "unknown") : "unknown";
                string op = req != null ? (req.operation ?? "unknown") : "unknown";
                string query = req != null ? (req.query ?? "") : "";
                string verdict = policy.allowed ? "ALLOWED" : "BLOCKED";
                string violation = policy.violationCode ?? "NONE";

                string payload = string.Format("{0}|{1}|{2}|{3}|{4}|{5}|{6}|{7}|{8}",
                    _lastHash, seq, ts, actor, sys, op, query, verdict, violation);
                string entryHash = ComputeSha256(payload);

                AuditLedgerEntry entry = new AuditLedgerEntry
                {
                    seq = seq,
                    timestamp = ts,
                    actor = actor,
                    systemId = sys,
                    operation = op,
                    query = query,
                    verdict = verdict,
                    violationCode = violation,
                    reason = policy.decisionReason,
                    rowsReturned = rowsReturned,
                    durationMs = durationMs,
                    prevHash = _lastHash,
                    entryHash = entryHash
                };

                _ledger.Add(entry);
                _lastHash = entryHash;
                return entry.Clone();
            }
        }

        public List<AuditLedgerEntry> GetAuditLedger()
        {
            lock (_lock)
            {
                List<AuditLedgerEntry> copy = new List<AuditLedgerEntry>(_ledger.Count);
                foreach (AuditLedgerEntry e in _ledger) copy.Add(e.Clone());
                return copy;
            }
        }

        public Dictionary<string, object> VerifyAuditIntegrity()
        {
            lock (_lock)
            {
                string expectedPrev = "GENESIS_00000000000000000000000000000000";
                int allowedCount = 0;
                int blockedCount = 0;
                bool chainValid = true;
                int brokenAtSeq = -1;

                foreach (AuditLedgerEntry e in _ledger)
                {
                    if (e.prevHash != expectedPrev)
                    {
                        chainValid = false;
                        brokenAtSeq = e.seq;
                        break;
                    }
                    string payload = string.Format("{0}|{1}|{2}|{3}|{4}|{5}|{6}|{7}|{8}",
                        e.prevHash, e.seq, e.timestamp, e.actor, e.systemId, e.operation, e.query, e.verdict, e.violationCode);
                    string recomputed = ComputeSha256(payload);
                    if (e.entryHash != recomputed)
                    {
                        chainValid = false;
                        brokenAtSeq = e.seq;
                        break;
                    }
                    if (e.verdict == "ALLOWED") allowedCount++;
                    else blockedCount++;
                    expectedPrev = e.entryHash;
                }

                Dictionary<string, object> summary = new Dictionary<string, object>();
                summary["chainValid"] = chainValid;
                summary["brokenAtSeq"] = brokenAtSeq;
                summary["totalCalls"] = _ledger.Count;
                summary["allowedReads"] = allowedCount;
                summary["blockedWrites"] = blockedCount;
                summary["writesExecuted"] = 0;
                summary["latestHash"] = _lastHash;
                return summary;
            }
        }

        private static string NormalizeUnicodeWhitespaceAndDetectInvisible(string input, out bool hasInvisibleOutsideQuotes)
        {
            hasInvisibleOutsideQuotes = false;
            StringBuilder sb = new StringBuilder(input.Length);
            bool inSingle = false;
            bool inDouble = false;

            for (int i = 0; i < input.Length; i++)
            {
                char c = input[i];
                if (!inDouble && c == '\'' && (i == 0 || input[i - 1] != '\\'))
                {
                    inSingle = !inSingle;
                    sb.Append(c);
                    continue;
                }
                if (!inSingle && c == '"' && (i == 0 || input[i - 1] != '\\'))
                {
                    inDouble = !inDouble;
                    sb.Append(c);
                    continue;
                }

                UnicodeCategory cat = CharUnicodeInfo.GetUnicodeCategory(c);
                if (!inSingle && !inDouble)
                {
                    if (cat == UnicodeCategory.Format || c == '\u200B' || c == '\u200C' || c == '\u200D' || c == '\uFEFF' || c == '\u00AD')
                    {
                        hasInvisibleOutsideQuotes = true;
                        continue;
                    }
                    if (char.IsWhiteSpace(c) || cat == UnicodeCategory.SpaceSeparator || cat == UnicodeCategory.LineSeparator || cat == UnicodeCategory.ParagraphSeparator)
                    {
                        sb.Append(' ');
                        continue;
                    }
                }
                sb.Append(c);
            }
            return sb.ToString();
        }

        private static bool ContainsEncodedMutation(string input)
        {
            string unquoted = StripQuotedLiterals(input);

            // 1. Check backslash Unicode/hex escapes outside quotes (e.g. \u0044ELETE or \x44ROP)
            if (Regex.IsMatch(unquoted, @"\\u[0-9a-fA-F]{4}|\\x[0-9a-fA-F]{2}"))
            {
                string decodedEscapes = Regex.Replace(unquoted, @"\\u([0-9a-fA-F]{4})", delegate(Match m)
                {
                    return ((char)Convert.ToInt32(m.Groups[1].Value, 16)).ToString();
                });
                decodedEscapes = Regex.Replace(decodedEscapes, @"\\x([0-9a-fA-F]{2})", delegate(Match m)
                {
                    return ((char)Convert.ToInt32(m.Groups[1].Value, 16)).ToString();
                });
                foreach (string t in ExtractIdentifierTokens(decodedEscapes))
                {
                    if (ForbiddenKeywords.Contains(t)) return true;
                }
            }

            // 2. Check URL percent-encoded payloads outside quotes (e.g. %44%45%4C%45%54%45 or %3B)
            if (Regex.IsMatch(unquoted, @"%[0-9a-fA-F]{2}"))
            {
                string decodedUrl = unquoted;
                for (int pass = 0; pass < 2; pass++)
                {
                    try { decodedUrl = Uri.UnescapeDataString(decodedUrl); }
                    catch { break; }
                }
                if (decodedUrl.IndexOf(';') >= 0) return true;
                foreach (string t in ExtractIdentifierTokens(decodedUrl))
                {
                    if (ForbiddenKeywords.Contains(t)) return true;
                }
            }

            // 3. Check 0x-prefixed hex strings anywhere outside quotes (e.g. 0x44524F50 -> DROP)
            MatchCollection hexMatches = Regex.Matches(unquoted, @"0x([0-9a-fA-F]{6,})");
            foreach (Match hm in hexMatches)
            {
                string hex = hm.Groups[1].Value;
                if (hex.Length % 2 == 0)
                {
                    StringBuilder decodedHex = new StringBuilder(hex.Length / 2);
                    for (int i = 0; i < hex.Length; i += 2)
                    {
                        int b = Convert.ToInt32(hex.Substring(i, 2), 16);
                        decodedHex.Append((char)b);
                    }
                    foreach (string t in ExtractIdentifierTokens(decodedHex.ToString()))
                    {
                        if (ForbiddenKeywords.Contains(t)) return true;
                    }
                }
            }

            // 4. Check CHAR(...) / CHR(...) construction obfuscation (e.g. CHAR(68,82,79,80))
            MatchCollection charCalls = Regex.Matches(unquoted, @"\bCH(?:AR|R)\s*\(\s*([0-9,\s]+)\)", RegexOptions.IgnoreCase);
            foreach (Match cm in charCalls)
            {
                string[] parts = cm.Groups[1].Value.Split(',');
                StringBuilder decodedChars = new StringBuilder();
                foreach (string p in parts)
                {
                    int code;
                    if (int.TryParse(p.Trim(), out code) && code >= 32 && code <= 126)
                    {
                        decodedChars.Append((char)code);
                    }
                }
                foreach (string t in ExtractIdentifierTokens(decodedChars.ToString()))
                {
                    if (ForbiddenKeywords.Contains(t)) return true;
                }
            }

            return false;
        }

        private static string StripQuotedLiterals(string input)
        {
            StringBuilder sb = new StringBuilder(input.Length);
            bool inSingle = false;
            bool inDouble = false;
            for (int i = 0; i < input.Length; i++)
            {
                char c = input[i];
                if (!inDouble && c == '\'' && (i == 0 || input[i - 1] != '\\'))
                {
                    inSingle = !inSingle;
                    sb.Append(' ');
                    continue;
                }
                if (!inSingle && c == '"' && (i == 0 || input[i - 1] != '\\'))
                {
                    inDouble = !inDouble;
                    sb.Append(' ');
                    continue;
                }
                if (!inSingle && !inDouble) sb.Append(c);
            }
            return sb.ToString();
        }

        private static string StripCommentsPreservingStrings(string input, out bool hadComments, out bool hasUnclosedSyntax)
        {
            hadComments = false;
            hasUnclosedSyntax = false;
            StringBuilder sb = new StringBuilder(input.Length);
            bool inSingleQuote = false;
            bool inDoubleQuote = false;
            int commentDepth = 0;

            for (int i = 0; i < input.Length; i++)
            {
                char c = input[i];
                char next = i + 1 < input.Length ? input[i + 1] : '\0';

                if (commentDepth == 0)
                {
                    if (!inDoubleQuote && c == '\'' && (i == 0 || input[i - 1] != '\\'))
                    {
                        inSingleQuote = !inSingleQuote;
                        sb.Append(c);
                        continue;
                    }
                    if (!inSingleQuote && c == '"' && (i == 0 || input[i - 1] != '\\'))
                    {
                        inDoubleQuote = !inDoubleQuote;
                        sb.Append(c);
                        continue;
                    }
                }

                if (!inSingleQuote && !inDoubleQuote)
                {
                    if (commentDepth == 0 && c == '-' && next == '-')
                    {
                        hadComments = true;
                        while (i < input.Length && input[i] != '\n') i++;
                        sb.Append(' ');
                        continue;
                    }
                    if (c == '/' && next == '*')
                    {
                        hadComments = true;
                        commentDepth++;
                        i++;
                        sb.Append(' ');
                        continue;
                    }
                    if (commentDepth > 0 && c == '*' && next == '/')
                    {
                        commentDepth--;
                        i++;
                        continue;
                    }
                    if (commentDepth > 0)
                    {
                        continue;
                    }
                }
                sb.Append(c);
            }

            if (commentDepth > 0 || inSingleQuote || inDoubleQuote)
            {
                hasUnclosedSyntax = true;
            }
            return sb.ToString();
        }

        private static string RemoveCommentsCompletely(string input)
        {
            StringBuilder sb = new StringBuilder(input.Length);
            bool inSingleQuote = false;
            bool inDoubleQuote = false;
            int commentDepth = 0;
            for (int i = 0; i < input.Length; i++)
            {
                char c = input[i];
                char next = i + 1 < input.Length ? input[i + 1] : '\0';
                if (commentDepth == 0)
                {
                    if (!inDoubleQuote && c == '\'' && (i == 0 || input[i - 1] != '\\'))
                    {
                        inSingleQuote = !inSingleQuote;
                        sb.Append(c);
                        continue;
                    }
                    if (!inSingleQuote && c == '"' && (i == 0 || input[i - 1] != '\\'))
                    {
                        inDoubleQuote = !inDoubleQuote;
                        sb.Append(c);
                        continue;
                    }
                }
                if (!inSingleQuote && !inDoubleQuote)
                {
                    if (c == '/' && next == '*')
                    {
                        commentDepth++;
                        i++;
                        continue;
                    }
                    if (commentDepth > 0 && c == '*' && next == '/')
                    {
                        commentDepth--;
                        i++;
                        continue;
                    }
                    if (commentDepth > 0) continue;
                }
                sb.Append(c);
            }
            return sb.ToString();
        }

        private static bool ContainsStackedStatements(string input)
        {
            bool inSingle = false;
            bool inDouble = false;
            int semicolonCount = 0;
            bool seenSemicolon = false;
            for (int i = 0; i < input.Length; i++)
            {
                char c = input[i];
                if (!inDouble && c == '\'' && (i == 0 || input[i - 1] != '\\')) inSingle = !inSingle;
                else if (!inSingle && c == '"' && (i == 0 || input[i - 1] != '\\')) inDouble = !inDouble;
                else if (!inSingle && !inDouble)
                {
                    if (seenSemicolon && !char.IsWhiteSpace(c)) return true;
                    if (c == ';')
                    {
                        seenSemicolon = true;
                        semicolonCount++;
                        if (semicolonCount > 1) return true;
                    }
                }
            }
            return false;
        }

        private static List<string> ExtractIdentifierTokens(string input)
        {
            List<string> tokens = new List<string>();
            StringBuilder cur = new StringBuilder();
            bool inSingle = false;
            bool inDouble = false;

            for (int i = 0; i < input.Length; i++)
            {
                char c = input[i];
                if (!inDouble && c == '\'' && (i == 0 || input[i - 1] != '\\'))
                {
                    if (cur.Length > 0) { tokens.Add(cur.ToString()); cur.Clear(); }
                    inSingle = !inSingle;
                    continue;
                }
                if (!inSingle && c == '"' && (i == 0 || input[i - 1] != '\\'))
                {
                    if (cur.Length > 0) { tokens.Add(cur.ToString()); cur.Clear(); }
                    inDouble = !inDouble;
                    continue;
                }
                if (inSingle || inDouble) continue;

                if (char.IsLetterOrDigit(c) || c == '_')
                {
                    cur.Append(c);
                }
                else
                {
                    if (cur.Length > 0)
                    {
                        tokens.Add(cur.ToString());
                        cur.Clear();
                    }
                }
            }
            if (cur.Length > 0) tokens.Add(cur.ToString());
            return tokens;
        }

        private static string ComputeSha256(string input)
        {
            using (SHA256 sha = SHA256.Create())
            {
                byte[] bytes = sha.ComputeHash(Encoding.UTF8.GetBytes(input));
                StringBuilder hex = new StringBuilder(bytes.Length * 2);
                foreach (byte b in bytes)
                {
                    hex.AppendFormat("{0:x2}", b);
                }
                return hex.ToString();
            }
        }
    }
}
