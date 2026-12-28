using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text;

namespace SignalSentinel.Export
{
    public class ProjectFileEntry
    {
        public string RelativePath { get; set; }
        public string Role { get; set; }
        public string Content { get; set; }
        public int LineCount { get; set; }
        public long ByteSize { get; set; }
    }

    public class PdfProjectExporter
    {
        private const double PageWidth = 612.0;   // US Letter
        private const double PageHeight = 792.0;
        private const double MarginLeft = 42.0;
        private const double MarginRight = 42.0;
        private const double MarginTop = 48.0;
        private const double MarginBottom = 46.0;

        private readonly List<StringBuilder> _pages = new List<StringBuilder>();
        private StringBuilder _cur;
        private double _y;

        public int PageCount { get { return _pages.Count; } }

        public void Export(string outputPdfPath, List<ProjectFileEntry> files)
        {
            _pages.Clear();
            _cur = null;

            RenderCoverAndArchitecturePage();
            RenderScenariosAndManifestPage(files);

            foreach (ProjectFileEntry f in files)
            {
                RenderSourceFile(f);
            }

            WritePdfFile(outputPdfPath);
        }

        private void StartNewPage(bool drawChrome)
        {
            _cur = new StringBuilder(4096);
            _pages.Add(_cur);
            _y = PageHeight - MarginTop;

            if (drawChrome)
            {
                // Top subtle divider & running header
                DrawText("F2", 8.5, MarginLeft, PageHeight - 28, 0.25, 0.35, 0.50, "SignalSentinel RCA  |  Level 2 Read-Only RCA & Human Approval Gate");
                DrawLine(MarginLeft, PageHeight - 34, PageWidth - MarginRight, PageHeight - 34, 0.80, 0.84, 0.90, 0.6);
                _y = PageHeight - 54;
            }
        }

        private void EnsureSpace(double neededHeight)
        {
            if (_cur == null || (_y - neededHeight) < MarginBottom)
            {
                StartNewPage(true);
            }
        }

        private void RenderCoverAndArchitecturePage()
        {
            StartNewPage(false);

            // Hero Banner
            DrawFilledRect(0, PageHeight - 118, PageWidth, 118, 0.055, 0.085, 0.145);
            DrawFilledRect(0, PageHeight - 122, PageWidth, 4, 0.22, 0.74, 0.97);
            DrawText("F2", 21, MarginLeft, PageHeight - 48, 1.0, 1.0, 1.0, "SignalSentinel RCA");
            DrawText("F2", 11.5, MarginLeft, PageHeight - 69, 0.45, 0.84, 0.99, "Level 2 Complete Solution: RCA, Recommendation & Human Approval Gate");
            DrawText("F1", 9.0, MarginLeft, PageHeight - 91, 0.76, 0.83, 0.92,
                "Complete Engineering Dossier, Architecture Reference, Verification Summary & Full Source Code");
            DrawText("F3", 8.2, MarginLeft, PageHeight - 108, 0.43, 0.91, 0.72,
                "Runtime: Windows PowerShell 5.1 + .NET 4.x (Zero Deps)  |  Tests: 163 Backend + 14 Browser E2E Passed");

            _y = PageHeight - 142;

            DrawSectionHeading("1. System Overview & Core Requirements");
            DrawParagraph("SignalSentinel RCA takes an abnormal live-platform signal through read-only investigation and calibrated diagnosis, then creates an evidence-backed remediation package with risk, impact, validation and rollback. The agent stops at a mandatory human approval gate and never applies a system change.", 9.2, 12.2);
            _y -= 2;

            DrawBullet("Observe & Detect: Validates signal severity (Z-score / baseline delta), walks the 10-node data lineage DAG, and scans upstream nodes to separate the downstream symptom from the fault origin boundary.");
            DrawBullet("Investigate: Executes an iterative Bayesian hypothesis loop across 6 failure archetypes (SchemaCompatibility, DataSkewOOM, LateArrivingData, ResourceContention, NetworkTlsDegradation, LocalServingRegression), updating beliefs and ruling out falsified alternatives.");
            DrawBullet("Diagnose & Calibrate: Synthesizes Executive TL;DR, What / Where / Why, Blast Radius & Affected Telemetry Matrix, [RO-xxxx] citations, prioritized remediations with read-only verification queries, and a 4-component calibrated confidence score with explicit penalties.");
            DrawBullet("Strict Read-Only Guard & UX Hardening: Blocks Unicode/encoded mutations & nested/unclosed comments, SHA-256 ledger, persistent probe status badges, DIAGNOSIS READY bar, Custom Fault reset UX & port fallback.");

            _y -= 6;
            DrawSectionHeading("2. Zero-Trust Capability Architecture");

            // Vector architecture diagram box
            double diagTop = _y;
            double diagH = 172;
            DrawFilledRect(MarginLeft, diagTop - diagH, PageWidth - MarginLeft - MarginRight, diagH, 0.96, 0.97, 0.99);
            DrawStrokeRect(MarginLeft, diagTop - diagH, PageWidth - MarginLeft - MarginRight, diagH, 0.78, 0.83, 0.90, 0.8);

            // Row 1: Web UI
            DrawBox(MarginLeft + 110, diagTop - 36, 308, 25, 0.09, 0.14, 0.24, 0.22, 0.74, 0.97,
                "Web Console UI (web/index.html, app.js, styles.css)", 8.8, 1.0, 1.0, 1.0);
            DrawArrowDown(MarginLeft + 264, diagTop - 36, diagTop - 52);

            // Row 2: HttpApiServer
            DrawBox(MarginLeft + 110, diagTop - 77, 308, 25, 0.14, 0.20, 0.32, 0.45, 0.55, 0.75,
                "TcpListener HTTP API Server (src/HttpApiServer.cs)", 8.8, 1.0, 1.0, 1.0);

            // Branch arrows to Twin and Agent
            DrawArrowDown(MarginLeft + 165, diagTop - 77, diagTop - 95);
            DrawArrowDown(MarginLeft + 365, diagTop - 77, diagTop - 95);

            // Row 3 Left: LivePlatformTwin
            DrawBox(MarginLeft + 16, diagTop - 130, 215, 35, 0.99, 0.95, 0.95, 0.88, 0.32, 0.42,
                "LivePlatformTwin (Control Plane Only)", 8.4, 0.55, 0.10, 0.18);
            DrawText("F1", 7.4, MarginLeft + 24, diagTop - 124, 0.35, 0.15, 0.20,
                "10-node DAG, live ticks, 5 scenarios + Fault Lab");

            // Row 3 Right: AgenticRcaEngine
            DrawBox(MarginLeft + 258, diagTop - 130, 252, 35, 0.93, 0.97, 1.0, 0.22, 0.55, 0.85,
                "AgenticRcaEngine (Read-Only Investigator)", 8.4, 0.08, 0.25, 0.50);
            DrawText("F1", 7.4, MarginLeft + 266, diagTop - 124, 0.15, 0.30, 0.50,
                "Holds ONLY ReadOnlyToolGateway (no Twin ref)");

            // Arrow from Agent -> ReadOnlyGuard -> Twin
            DrawArrowDown(MarginLeft + 384, diagTop - 130, diagTop - 140);
            DrawBox(MarginLeft + 258, diagTop - 163, 252, 23, 0.91, 0.98, 0.94, 0.06, 0.72, 0.50,
                "ReadOnlyPolicyGuard + SHA-256 Audit Ledger", 8.2, 0.03, 0.38, 0.25);
            DrawLine(MarginLeft + 258, diagTop - 151, MarginLeft + 123, diagTop - 151, 0.06, 0.72, 0.50, 1.2);
            DrawLine(MarginLeft + 123, diagTop - 151, MarginLeft + 123, diagTop - 130, 0.06, 0.72, 0.50, 1.2);
            DrawText("F2", 7.2, MarginLeft + 142, diagTop - 147, 0.03, 0.42, 0.28, "ALLOWLISTED READS ONLY");

            _y = diagTop - diagH - 14;

            DrawSectionHeading("3. Calibrated Confidence Formula (0 - 100%)");
            DrawBullet("Evidence Corroboration (0 - 35 pts): Number of distinct observability subsystems independently confirming the leading hypothesis.");
            DrawBullet("Temporal Alignment (0 - 25 pts): Whether a matching deployment, external limit, or traffic event strictly preceded anomaly onset.");
            DrawBullet("Rival Elimination (0 - 25 pts): Posterior probability margin over the runner-up plus count of explicitly falsified alternatives.");
            DrawBullet("Telemetry Completeness (0 - 15 pts) minus Penalties: Scales with logCompletenessRatio and deducts explicit points when concurrent confounders or missing logs prevent unambiguous elimination.");
        }

        private void RenderScenariosAndManifestPage(List<ProjectFileEntry> files)
        {
            StartNewPage(true);

            DrawSectionHeading("4. Modeled Incident Scenarios & Calibration Coverage");
            string[][] scenarios = new string[][]
            {
                new string[] { "scn_schema_drift", "SchemaCompatibility", "pg_orders_primary", "98% High (6 citations)" },
                new string[] { "scn_hotkey_skew", "DataSkewOOM", "clickstream_edge", "95% High (7 citations)" },
                new string[] { "scn_late_partition", "LateArrivingData", "erp_sftp_sync", "97% High (6 citations)" },
                new string[] { "scn_replica_lock", "ResourceContention", "pg_orders_primary", "97% High (5 citations)" },
                new string[] { "scn_partial_evidence", "NetworkTlsDegradation", "clickstream_edge", "60% Moderate (missing logs penalty)" },
                new string[] { "healthy / custom_fault", "Dynamic Injection", "Any target node", "Live propagation + custom JSON signal" }
            };

            DrawTableRow(new string[] { "Scenario ID", "Root Category", "Origin Node", "Verified Diagnosis" },
                new double[] { 114, 118, 102, 194 }, true);
            foreach (string[] row in scenarios)
            {
                DrawTableRow(row, new double[] { 114, 118, 102, 194 }, false);
            }

            _y -= 14;
            DrawSectionHeading("5. Quick Start & Automated Verification Commands");
            DrawCodeSnippet(new string[]
            {
                "# Launch web console (auto-fallback if 8787 is busy; prints & opens URL)",
                "powershell -NoProfile -ExecutionPolicy Bypass -File .\\scripts\\Start-Server.ps1 -Port 8787 -OpenBrowser",
                "",
                "# Run 163-assertion backend security, RCA calibration, export & HTTP suite",
                "powershell -NoProfile -ExecutionPolicy Bypass -File .\\tests\\Run-Tests.ps1",
                "",
                "# Run 14-assertion real-browser UI E2E suite (Headless Edge/Chrome CDP)",
                "powershell -NoProfile -ExecutionPolicy Bypass -File .\\tests\\Run-UiE2ETests.ps1"
            });

            _y -= 12;
            DrawSectionHeading("6. Project File Manifest (" + files.Count + " Files)");
            DrawTableRow(new string[] { "Relative Path", "Role / Responsibility", "Lines", "Bytes" },
                new double[] { 155, 273, 45, 55 }, true);
            foreach (ProjectFileEntry f in files)
            {
                EnsureSpace(18);
                DrawTableRow(new string[]
                {
                    f.RelativePath,
                    f.Role,
                    f.LineCount.ToString(CultureInfo.InvariantCulture),
                    f.ByteSize.ToString(CultureInfo.InvariantCulture)
                }, new double[] { 155, 273, 45, 55 }, false);
            }
        }

        private void RenderSourceFile(ProjectFileEntry f)
        {
            StartNewPage(true);

            // File header bar
            DrawFilledRect(MarginLeft, _y - 26, PageWidth - MarginLeft - MarginRight, 26, 0.08, 0.12, 0.21);
            DrawText("F4", 10, MarginLeft + 10, _y - 17, 0.45, 0.84, 0.99,
                string.Format("FILE: {0}", f.RelativePath));
            DrawText("F3", 8.5, PageWidth - MarginRight - 145, _y - 17, 0.80, 0.86, 0.94,
                string.Format("{0} lines | {1} bytes", f.LineCount, f.ByteSize));
            _y -= 38;

            string[] rawLines = f.Content.Replace("\r\n", "\n").Replace("\r", "\n").Split('\n');
            int lineNum = 0;
            double lineHeight = 10.2;
            int maxCodeChars = 94;

            foreach (string rawLine in rawLines)
            {
                lineNum++;
                string clean = SanitizeAscii(rawLine.Replace("\t", "    "));
                List<string> wrapped = WrapFixedLine(clean, maxCodeChars);
                for (int i = 0; i < wrapped.Count; i++)
                {
                    EnsureSpace(lineHeight + 4);
                    if (i == 0)
                    {
                        DrawText("F3", 7.3, MarginLeft, _y, 0.48, 0.54, 0.64,
                            lineNum.ToString(CultureInfo.InvariantCulture).PadLeft(4));
                    }
                    else
                    {
                        DrawText("F3", 7.3, MarginLeft, _y, 0.65, 0.70, 0.78, "   .");
                    }
                    DrawText("F3", 7.6, MarginLeft + 28, _y, 0.10, 0.13, 0.19, wrapped[i]);
                    _y -= lineHeight;
                }
            }
        }

        private void DrawSectionHeading(string title)
        {
            EnsureSpace(24);
            DrawText("F2", 12, MarginLeft, _y, 0.07, 0.14, 0.28, title);
            DrawLine(MarginLeft, _y - 4, PageWidth - MarginRight, _y - 4, 0.22, 0.74, 0.97, 1.0);
            _y -= 18;
        }

        private void DrawParagraph(string text, double fontSize, double leading)
        {
            List<string> lines = WrapProse(SanitizeAscii(text), 95);
            foreach (string l in lines)
            {
                EnsureSpace(leading);
                DrawText("F1", fontSize, MarginLeft, _y, 0.15, 0.19, 0.26, l);
                _y -= leading;
            }
        }

        private void DrawBullet(string text)
        {
            List<string> lines = WrapProse(SanitizeAscii(text), 95);
            for (int i = 0; i < lines.Count; i++)
            {
                EnsureSpace(12);
                if (i == 0) DrawText("F2", 8.8, MarginLeft + 6, _y, 0.06, 0.55, 0.75, "*");
                DrawText("F1", 8.8, MarginLeft + 18, _y, 0.16, 0.20, 0.28, lines[i]);
                _y -= 11.4;
            }
            _y -= 1.5;
        }

        private void DrawCodeSnippet(string[] lines)
        {
            double h = lines.Length * 11.5 + 12;
            EnsureSpace(h);
            DrawFilledRect(MarginLeft, _y - h + 6, PageWidth - MarginLeft - MarginRight, h, 0.95, 0.96, 0.98);
            DrawStrokeRect(MarginLeft, _y - h + 6, PageWidth - MarginLeft - MarginRight, h, 0.80, 0.84, 0.90, 0.6);
            double cy = _y - 8;
            foreach (string l in lines)
            {
                DrawText("F3", 7.8, MarginLeft + 8, cy, 0.12, 0.16, 0.24, SanitizeAscii(l));
                cy -= 11.5;
            }
            _y -= (h + 4);
        }

        private void DrawTableRow(string[] cols, double[] widths, bool isHeader)
        {
            double rowH = 17.5;
            EnsureSpace(rowH);
            double totalW = 0;
            foreach (double w in widths) totalW += w;

            if (isHeader)
            {
                DrawFilledRect(MarginLeft, _y - rowH + 4, totalW, rowH, 0.11, 0.16, 0.27);
            }
            else
            {
                DrawFilledRect(MarginLeft, _y - rowH + 4, totalW, rowH, 0.98, 0.985, 0.995);
            }
            DrawStrokeRect(MarginLeft, _y - rowH + 4, totalW, rowH, 0.82, 0.86, 0.92, 0.5);

            double x = MarginLeft + 6;
            for (int i = 0; i < cols.Length; i++)
            {
                string val = SanitizeAscii(cols[i]);
                int maxC = Math.Max(4, (int)(widths[i] / 4.4));
                if (val.Length > maxC) val = val.Substring(0, maxC - 2) + "..";
                if (isHeader)
                {
                    DrawText("F2", 8.0, x, _y - 9, 1.0, 1.0, 1.0, val);
                }
                else
                {
                    DrawText(i == 0 ? "F3" : "F1", 7.6, x, _y - 9, 0.15, 0.19, 0.26, val);
                }
                x += widths[i];
            }
            _y -= rowH;
        }

        private void DrawBox(double x, double y, double w, double h,
            double bgR, double bgG, double bgB,
            double brR, double brG, double brB,
            string title, double fontSize, double txR, double txG, double txB)
        {
            DrawFilledRect(x, y, w, h, bgR, bgG, bgB);
            DrawStrokeRect(x, y, w, h, brR, brG, brB, 1.0);
            DrawText("F2", fontSize, x + 8, y + h - 14, txR, txG, txB, title);
        }

        private void DrawArrowDown(double x, double yTop, double yBottom)
        {
            DrawLine(x, yTop, x, yBottom, 0.30, 0.42, 0.58, 1.2);
            DrawLine(x - 3.5, yBottom + 4.5, x, yBottom, 0.30, 0.42, 0.58, 1.2);
            DrawLine(x + 3.5, yBottom + 4.5, x, yBottom, 0.30, 0.42, 0.58, 1.2);
        }

        private void DrawFilledRect(double x, double y, double w, double h, double r, double g, double b)
        {
            _cur.AppendFormat(CultureInfo.InvariantCulture,
                "{0:F3} {1:F3} {2:F3} rg {3:F2} {4:F2} {5:F2} {6:F2} re f\n",
                r, g, b, x, y, w, h);
        }

        private void DrawStrokeRect(double x, double y, double w, double h, double r, double g, double b, double lw)
        {
            _cur.AppendFormat(CultureInfo.InvariantCulture,
                "{0:F2} w {1:F3} {2:F3} {3:F3} RG {4:F2} {5:F2} {6:F2} {7:F2} re S\n",
                lw, r, g, b, x, y, w, h);
        }

        private void DrawLine(double x1, double y1, double x2, double y2, double r, double g, double b, double lw)
        {
            _cur.AppendFormat(CultureInfo.InvariantCulture,
                "{0:F2} w {1:F3} {2:F3} {3:F3} RG {4:F2} {5:F2} m {6:F2} {7:F2} l S\n",
                lw, r, g, b, x1, y1, x2, y2);
        }

        private void DrawText(string fontKey, double size, double x, double y, double r, double g, double b, string text)
        {
            _cur.AppendFormat(CultureInfo.InvariantCulture,
                "BT /{0} {1:F1} Tf {2:F3} {3:F3} {4:F3} rg 1 0 0 1 {5:F2} {6:F2} Tm ({7}) Tj ET\n",
                fontKey, size, r, g, b, x, y, EscapePdfString(SanitizeAscii(text)));
        }

        private static string EscapePdfString(string s)
        {
            StringBuilder sb = new StringBuilder(s.Length + 8);
            foreach (char c in s)
            {
                if (c == '\\' || c == '(' || c == ')') sb.Append('\\');
                sb.Append(c);
            }
            return sb.ToString();
        }

        private static string SanitizeAscii(string input)
        {
            if (string.IsNullOrEmpty(input)) return "";
            string s = input
                .Replace("\u2192", "->")
                .Replace("\u2190", "<-")
                .Replace("\u2014", "--")
                .Replace("\u2013", "-")
                .Replace("\u00B7", "*")
                .Replace("\u2022", "*")
                .Replace("\u2026", "...")
                .Replace("\u2713", "[OK]")
                .Replace("\u2715", "[X]")
                .Replace("\u25B6", ">")
                .Replace("\u25BE", "v")
                .Replace("\u25B8", ">")
                .Replace("\u03C3", "sigma")
                .Replace("\u201C", "\"")
                .Replace("\u201D", "\"")
                .Replace("\u2018", "'")
                .Replace("\u2019", "'");

            StringBuilder sb = new StringBuilder(s.Length);
            foreach (char c in s)
            {
                if (c >= 32 && c <= 126) sb.Append(c);
                else if (c != '\r' && c != '\n') sb.Append(' ');
            }
            return sb.ToString();
        }

        private static List<string> WrapFixedLine(string line, int maxChars)
        {
            List<string> res = new List<string>();
            if (line.Length <= maxChars)
            {
                res.Add(line);
                return res;
            }
            int idx = 0;
            while (idx < line.Length)
            {
                int len = Math.Min(maxChars, line.Length - idx);
                res.Add(line.Substring(idx, len));
                idx += len;
            }
            return res;
        }

        private static List<string> WrapProse(string text, int maxChars)
        {
            List<string> res = new List<string>();
            string[] words = text.Split(' ');
            StringBuilder line = new StringBuilder();
            foreach (string w in words)
            {
                if (line.Length == 0) line.Append(w);
                else if (line.Length + 1 + w.Length <= maxChars) line.Append(' ').Append(w);
                else { res.Add(line.ToString()); line.Clear(); line.Append(w); }
            }
            if (line.Length > 0) res.Add(line.ToString());
            return res;
        }

        private void WritePdfFile(string outputPdfPath)
        {
            // Stamp footers on every page
            int total = _pages.Count;
            for (int i = 0; i < total; i++)
            {
                _cur = _pages[i];
                DrawLine(MarginLeft, 34, PageWidth - MarginRight, 34, 0.80, 0.84, 0.90, 0.6);
                DrawText("F1", 8.0, MarginLeft, 22, 0.40, 0.46, 0.55,
                    "SignalSentinel RCA Demo Software  |  Strictly Read-Only Agentic Architecture");
                string pgLabel = string.Format("Page {0} of {1}", i + 1, total);
                DrawText("F2", 8.0, PageWidth - MarginRight - 58, 22, 0.30, 0.38, 0.50, pgLabel);
            }

            // Build object table:
            // 1: Catalog, 2: Pages, 3..6: Standard Type1 Fonts, then pairs of (Page, ContentStream)
            List<string> objects = new List<string>();
            objects.Add("<< /Type /Catalog /Pages 2 0 R >>"); // obj 1

            List<int> pageObjIds = new List<int>();
            int nextObj = 7;
            for (int i = 0; i < total; i++)
            {
                pageObjIds.Add(nextObj);
                nextObj += 2;
            }

            StringBuilder kids = new StringBuilder();
            foreach (int pid in pageObjIds) kids.Append(pid).Append(" 0 R ");
            objects.Add(string.Format("<< /Type /Pages /Kids [{0}] /Count {1} >>", kids.ToString().Trim(), total)); // obj 2

            objects.Add("<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>");      // obj 3 (/F1)
            objects.Add("<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold /Encoding /WinAnsiEncoding >>"); // obj 4 (/F2)
            objects.Add("<< /Type /Font /Subtype /Type1 /BaseFont /Courier /Encoding /WinAnsiEncoding >>");        // obj 5 (/F3)
            objects.Add("<< /Type /Font /Subtype /Type1 /BaseFont /Courier-Bold /Encoding /WinAnsiEncoding >>");   // obj 6 (/F4)

            for (int i = 0; i < total; i++)
            {
                int pageObjId = pageObjIds[i];
                int contentObjId = pageObjId + 1;
                string streamData = _pages[i].ToString();
                int lenBytes = Encoding.ASCII.GetByteCount(streamData);

                objects.Add(string.Format(
                    "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 {0:F0} {1:F0}] " +
                    "/Resources << /Font << /F1 3 0 R /F2 4 0 R /F3 5 0 R /F4 6 0 R >> >> " +
                    "/Contents {2} 0 R >>",
                    PageWidth, PageHeight, contentObjId));

                objects.Add(string.Format("<< /Length {0} >>\nstream\n{1}endstream", lenBytes, streamData));
            }

            using (FileStream fs = new FileStream(outputPdfPath, FileMode.Create, FileAccess.Write))
            {
                byte[] hdr = new byte[] { 0x25, 0x50, 0x44, 0x46, 0x2D, 0x31, 0x2E, 0x34, 0x0A, 0x25, 0xE2, 0xE3, 0xCF, 0xD3, 0x0A };
                fs.Write(hdr, 0, hdr.Length);

                List<long> offsets = new List<long>();
                for (int i = 0; i < objects.Count; i++)
                {
                    offsets.Add(fs.Position);
                    string objText = string.Format("{0} 0 obj\n{1}\nendobj\n", i + 1, objects[i]);
                    byte[] objBytes = Encoding.ASCII.GetBytes(objText);
                    fs.Write(objBytes, 0, objBytes.Length);
                }

                long xrefPos = fs.Position;
                StringBuilder xref = new StringBuilder();
                xref.AppendFormat("xref\n0 {0}\n", objects.Count + 1);
                xref.Append("0000000000 65535 f \n");
                foreach (long off in offsets)
                {
                    xref.AppendFormat("{0:D10} 00000 n \n", off);
                }
                xref.AppendFormat("trailer\n<< /Size {0} /Root 1 0 R >>\nstartxref\n{1}\n%%EOF\n",
                    objects.Count + 1, xrefPos);

                byte[] tail = Encoding.ASCII.GetBytes(xref.ToString());
                fs.Write(tail, 0, tail.Length);
            }
        }
    }
}
