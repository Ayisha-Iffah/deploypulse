"""Generate REPORT.docx for the Scalable Services Assignment-2 (DeployPulse)."""

from docx import Document
from docx.shared import Pt, RGBColor, Inches, Cm
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_LINE_SPACING
from docx.enum.table import WD_TABLE_ALIGNMENT, WD_ALIGN_VERTICAL
from docx.oxml.ns import qn
from docx.oxml import OxmlElement
import copy

# ── Colour palette ────────────────────────────────────────────────────────────
NAVY    = RGBColor(0x1A, 0x3A, 0x6B)
RED     = RGBColor(0xC8, 0x10, 0x2E)
WHITE   = RGBColor(0xFF, 0xFF, 0xFF)
LGREY   = RGBColor(0xF0, 0xF4, 0xFA)
DGREY   = RGBColor(0x57, 0x60, 0x6A)
BLACK   = RGBColor(0x00, 0x00, 0x00)
CODBG   = RGBColor(0x1E, 0x1E, 0x2E)
CODFG   = RGBColor(0xCD, 0xD6, 0xF4)
GREEN   = RGBColor(0x2D, 0x9E, 0x5A)

doc = Document()

# ── Page margins ──────────────────────────────────────────────────────────────
for section in doc.sections:
    section.top_margin    = Cm(2.0)
    section.bottom_margin = Cm(2.0)
    section.left_margin   = Cm(2.5)
    section.right_margin  = Cm(2.5)

# ── Default body style ────────────────────────────────────────────────────────
style = doc.styles['Normal']
style.font.name = 'Calibri'
style.font.size = Pt(11)
style.font.color.rgb = BLACK

# ── Helper: shade a table cell ────────────────────────────────────────────────
def shade_cell(cell, hex_color: str):
    tc   = cell._tc
    tcPr = tc.get_or_add_tcPr()
    shd  = OxmlElement('w:shd')
    shd.set(qn('w:val'),   'clear')
    shd.set(qn('w:color'), 'auto')
    shd.set(qn('w:fill'),  hex_color)
    tcPr.append(shd)

def set_cell_border(cell, **kwargs):
    tc   = cell._tc
    tcPr = tc.get_or_add_tcPr()
    tcBorders = OxmlElement('w:tcBorders')
    for edge in ('top', 'left', 'bottom', 'right', 'insideH', 'insideV'):
        if edge in kwargs:
            tag = OxmlElement(f'w:{edge}')
            for k, v in kwargs[edge].items():
                tag.set(qn(k), v)
            tcBorders.append(tag)
    tcPr.append(tcBorders)

def set_row_height(row, height_cm):
    tr   = row._tr
    trPr = tr.get_or_add_trPr()
    trH  = OxmlElement('w:trHeight')
    trH.set(qn('w:val'), str(int(height_cm * 567)))
    trH.set(qn('w:hRule'), 'atLeast')
    trPr.append(trH)

# ── Helper: add a styled heading ──────────────────────────────────────────────
def add_heading(text, level=1, color=NAVY):
    p = doc.add_paragraph()
    p.paragraph_format.space_before = Pt(16 if level == 1 else 10)
    p.paragraph_format.space_after  = Pt(4)
    run = p.add_run(text)
    run.bold      = True
    run.font.size = Pt(16 if level == 1 else (13 if level == 2 else 11))
    run.font.color.rgb = color
    # bottom border on h1
    if level == 1:
        pPr  = p._p.get_or_add_pPr()
        pBdr = OxmlElement('w:pBdr')
        bot  = OxmlElement('w:bottom')
        bot.set(qn('w:val'),   'single')
        bot.set(qn('w:sz'),    '6')
        bot.set(qn('w:space'), '1')
        bot.set(qn('w:color'), '1A3A6B')
        pBdr.append(bot)
        pPr.append(pBdr)
    return p

# ── Helper: body paragraph ─────────────────────────────────────────────────────
def add_body(text, bold=False, italic=False, color=BLACK, space_after=6):
    p   = doc.add_paragraph()
    p.paragraph_format.space_after = Pt(space_after)
    run = p.add_run(text)
    run.bold         = bold
    run.italic       = italic
    run.font.color.rgb = color
    return p

# ── Helper: bullet ─────────────────────────────────────────────────────────────
def add_bullet(text):
    p   = doc.add_paragraph(style='List Bullet')
    p.paragraph_format.space_after  = Pt(3)
    p.paragraph_format.left_indent  = Inches(0.25)
    run = p.add_run(text)
    run.font.size = Pt(10.5)
    return p

# ── Helper: code block ─────────────────────────────────────────────────────────
def add_code(text):
    p   = doc.add_paragraph()
    p.paragraph_format.space_before = Pt(4)
    p.paragraph_format.space_after  = Pt(4)
    p.paragraph_format.left_indent  = Inches(0.2)
    # background shading on paragraph
    pPr = p._p.get_or_add_pPr()
    shd = OxmlElement('w:shd')
    shd.set(qn('w:val'),   'clear')
    shd.set(qn('w:color'), 'auto')
    shd.set(qn('w:fill'),  '1E1E2E')
    pPr.append(shd)
    run = p.add_run(text)
    run.font.name       = 'Courier New'
    run.font.size       = Pt(8.5)
    run.font.color.rgb  = CODFG
    return p

# ── Helper: screenshot placeholder ───────────────────────────────────────────
def add_screenshot_box(caption, instructions):
    tbl = doc.add_table(rows=1, cols=1)
    tbl.style = 'Table Grid'
    cell = tbl.rows[0].cells[0]
    shade_cell(cell, 'F0F4FA')
    cell.width = Inches(6)
    p1 = cell.paragraphs[0]
    p1.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p1.paragraph_format.space_before = Pt(8)
    r1 = p1.add_run('[ SCREENSHOT ]')
    r1.bold = True
    r1.font.color.rgb = RGBColor(0x8B, 0x94, 0x9E)
    r1.font.size = Pt(9)

    p2 = cell.add_paragraph()
    p2.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r2 = p2.add_run(caption)
    r2.bold = True
    r2.font.size = Pt(10.5)
    r2.font.color.rgb = NAVY

    p3 = cell.add_paragraph()
    p3.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p3.paragraph_format.space_after = Pt(8)
    r3 = p3.add_run(instructions)
    r3.italic = True
    r3.font.size = Pt(9)
    r3.font.color.rgb = DGREY

    doc.add_paragraph().paragraph_format.space_after = Pt(4)

# ── Helper: styled table with header row ──────────────────────────────────────
def add_table(headers, rows, col_widths=None):
    tbl = doc.add_table(rows=1 + len(rows), cols=len(headers))
    tbl.style = 'Table Grid'
    # Header row
    hdr = tbl.rows[0]
    for i, h in enumerate(headers):
        cell = hdr.cells[i]
        shade_cell(cell, '1A3A6B')
        p   = cell.paragraphs[0]
        run = p.add_run(h)
        run.bold = True
        run.font.color.rgb = WHITE
        run.font.size = Pt(9.5)
        cell.vertical_alignment = WD_ALIGN_VERTICAL.CENTER
    # Data rows
    for ri, row_data in enumerate(rows):
        row = tbl.rows[ri + 1]
        fill = 'F6F8FA' if ri % 2 == 1 else 'FFFFFF'
        for ci, cell_text in enumerate(row_data):
            cell = row.cells[ci]
            shade_cell(cell, fill)
            p   = cell.paragraphs[0]
            run = p.add_run(cell_text)
            run.font.size = Pt(9.5)
            cell.vertical_alignment = WD_ALIGN_VERTICAL.CENTER
    # Column widths
    if col_widths:
        for ri2, row in enumerate(tbl.rows):
            for ci2, cell in enumerate(row.cells):
                cell.width = Inches(col_widths[ci2])
    doc.add_paragraph().paragraph_format.space_after = Pt(2)
    return tbl

# ══════════════════════════════════════════════════════════════════════════════
#  COVER PAGE
# ══════════════════════════════════════════════════════════════════════════════
# Title block
p = doc.add_paragraph()
p.alignment = WD_ALIGN_PARAGRAPH.CENTER
p.paragraph_format.space_before = Pt(24)
run = p.add_run('BIRLA INSTITUTE OF TECHNOLOGY & SCIENCE, PILANI')
run.bold = True; run.font.size = Pt(13); run.font.color.rgb = RED

p2 = doc.add_paragraph()
p2.alignment = WD_ALIGN_PARAGRAPH.CENTER
run2 = p2.add_run('Work Integrated Learning Programme')
run2.font.size = Pt(11); run2.font.color.rgb = DGREY

doc.add_paragraph()

p3 = doc.add_paragraph()
p3.alignment = WD_ALIGN_PARAGRAPH.CENTER
run3 = p3.add_run('Scalable Services Assignment-2')
run3.bold = True; run3.font.size = Pt(22); run3.font.color.rgb = NAVY

p4 = doc.add_paragraph()
p4.alignment = WD_ALIGN_PARAGRAPH.CENTER
run4 = p4.add_run('Microservices-Based Deployment Governance Platform')
run4.font.size = Pt(13); run4.italic = True; run4.font.color.rgb = DGREY

doc.add_paragraph()

# Meta table
meta = doc.add_table(rows=8, cols=2)
meta.alignment = WD_TABLE_ALIGNMENT.CENTER
info = [
    ('Project Name',       'DeployPulse'),
    ('Domain',             'Enterprise Deployment Governance (SAP-inspired)'),
    ('Core Principle',     'Single Responsibility'),
    ('Arch. Components',   'Message Queue (RabbitMQ) + Circuit Breaker (pybreaker)'),
    ('Services',           '5 microservices + 1 dashboard (nginx)'),
    ('Orchestration',      'Docker Compose (dev) + Kubernetes (prod)'),
    ('Group',              'NexusCore'),
    ('Date',               'December 2026'),
]
for i, (k, v) in enumerate(info):
    fill = 'EEF2F7' if i % 2 == 0 else 'FFFFFF'
    c0, c1 = meta.rows[i].cells[0], meta.rows[i].cells[1]
    shade_cell(c0, fill); shade_cell(c1, fill)
    c0.width = Inches(2.0); c1.width = Inches(4.0)
    r = c0.paragraphs[0].add_run(k)
    r.bold = True; r.font.size = Pt(10); r.font.color.rgb = NAVY
    c1.paragraphs[0].add_run(v).font.size = Pt(10)

# ── Team Members ──────────────────────────────────────────────────────────────
doc.add_paragraph()

p_team_lbl = doc.add_paragraph()
p_team_lbl.alignment = WD_ALIGN_PARAGRAPH.CENTER
r_lbl = p_team_lbl.add_run('Team Members')
r_lbl.bold = True; r_lbl.font.size = Pt(12); r_lbl.font.color.rgb = NAVY

doc.add_paragraph()

team_members = [
    ('Ayisha Iffah',       '2025SL93022'),
    ('Christa T S',        '2025SL93033'),
    ('Jerin Jaison',       '2025SL93035'),
    ('Sathyabhama Shibu',  '2025SL93085'),
]

team_tbl = doc.add_table(rows=1 + len(team_members), cols=3)
team_tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
team_tbl.style = 'Table Grid'

# Header row
hdr_cells = team_tbl.rows[0].cells
for ci, hdr_text in enumerate(['#', 'Name', 'Roll Number']):
    shade_cell(hdr_cells[ci], '1A3A6B')
    r = hdr_cells[ci].paragraphs[0].add_run(hdr_text)
    r.bold = True; r.font.color.rgb = WHITE; r.font.size = Pt(10)
    hdr_cells[ci].paragraphs[0].alignment = WD_ALIGN_PARAGRAPH.CENTER

# Data rows
for i, (name, roll) in enumerate(team_members):
    row  = team_tbl.rows[i + 1]
    fill = 'EEF2F7' if i % 2 == 0 else 'FFFFFF'
    for ci2, cell in enumerate(row.cells):
        shade_cell(cell, fill)
    # serial number
    sn = row.cells[0].paragraphs[0].add_run(str(i + 1))
    sn.font.size = Pt(10); sn.bold = True; sn.font.color.rgb = NAVY
    row.cells[0].paragraphs[0].alignment = WD_ALIGN_PARAGRAPH.CENTER
    row.cells[0].width = Inches(0.4)
    # name
    nm = row.cells[1].paragraphs[0].add_run(name)
    nm.font.size = Pt(10); nm.bold = True
    row.cells[1].width = Inches(3.0)
    # roll number
    rn = row.cells[2].paragraphs[0].add_run(roll)
    rn.font.size = Pt(10); rn.font.color.rgb = DGREY
    row.cells[2].width = Inches(2.0)

doc.add_page_break()

# ══════════════════════════════════════════════════════════════════════════════
#  TABLE OF CONTENTS
# ══════════════════════════════════════════════════════════════════════════════
p_toc_title = doc.add_paragraph()
p_toc_title.alignment = WD_ALIGN_PARAGRAPH.CENTER
p_toc_title.paragraph_format.space_before = Pt(10)
p_toc_title.paragraph_format.space_after  = Pt(4)
r_toc = p_toc_title.add_run('Table of Contents')
r_toc.bold = True; r_toc.font.size = Pt(18); r_toc.font.color.rgb = NAVY

# decorative rule
pPr_toc  = p_toc_title._p.get_or_add_pPr()
pBdr_toc = OxmlElement('w:pBdr')
bot_toc  = OxmlElement('w:bottom')
bot_toc.set(qn('w:val'),   'single')
bot_toc.set(qn('w:sz'),    '6')
bot_toc.set(qn('w:space'), '1')
bot_toc.set(qn('w:color'), '1A3A6B')
pBdr_toc.append(bot_toc)
pPr_toc.append(pBdr_toc)

doc.add_paragraph()

toc_entries = [
    # (indent_level, section_number, title, description)
    (0, '1',     'Part 1 — Principle & Service Table',       'The four-line principle statement and the full service responsibility table'),
    (1, '1.1',   'The Four Lines',                           'Principle · Why · Where · How it is demonstrated'),
    (1, '1.2',   'Service Table',                            'Five services — responsibility, data store, API, /health endpoint'),
    (0, '2',     'System Architecture',                      'ASCII service-interaction diagram and deployment state machine'),
    (1, '2.1',   'Service Interaction Diagram',              'Browser → REST → gRPC → AMQP fan-out flow'),
    (1, '2.2',   'Deployment State Machine',                 'SUBMITTED → VALIDATING → … → COMPLETED / FAILED'),
    (0, '3',     'Architectural Components',                 'Message Queue and Circuit Breaker — design rationale'),
    (1, '3.1',   'Component 1 — Message Queue (RabbitMQ)',   'Topic exchange, dead-letter exchange, outbox pattern'),
    (1, '3.2',   'Component 2 — Circuit Breaker (pybreaker)','fail_max, reset_timeout, state machine, /health endpoint'),
    (1, '3.3',   'Communication Justification',              'REST / gRPC / AMQP / SSE — reason for each interaction'),
    (0, '4',     'Application Screenshots',                  'Ten labelled screenshot placeholders for the running application'),
    (0, '5',     'API Evidence',                             'curl commands and expected JSON responses for all key endpoints'),
    (1, '5.1',   'GET /health',                              'Basic liveness check'),
    (1, '5.2',   'GET /health/detailed',                     'Full dependency check including circuit breaker state'),
    (1, '5.3',   'GET /health/circuit-breaker',              'Real-time circuit breaker state'),
    (1, '5.4',   'POST /v1/requests',                        'Submit a deployment request — 201 response'),
    (1, '5.5',   'GET /v1/stats',                            'Aggregate counts by status, environment, service'),
    (1, '5.6',   'Consumer Service /health Endpoints',       'approval / audit / notification health on ports 8080–8082'),
    (0, '6',     'Failure Demonstrations',                   'Circuit breaker tripping and Kubernetes self-healing'),
    (1, '6.1',   'Circuit Breaker — validation_service down','Step-by-step: CLOSED → OPEN → HALF-OPEN → CLOSED'),
    (1, '6.2',   'Kubernetes Self-Healing — pod restart',    'kubectl delete pod → automatic replacement via Deployment controller'),
    (0, '7',     'Docker — Containerisation',                'Before/after comparison, Dockerfile strategy, push commands'),
    (1, '7.1',   'Before & After Docker',                    'Side-by-side comparison of manual vs containerised deployment'),
    (1, '7.2',   'Dockerfile Base Image Justification',      'python:3.11-slim and nginx:alpine rationale'),
    (1, '7.3',   'Push Images to Registry',                  'docker compose build / push workflow'),
    (0, '8',     'Kubernetes Deployment',                    'Ten manifests in k8s/ — apply order, NodePort access'),
    (1, '8.1',   'Manifest Structure',                       'namespace · configmap · pvcs · per-service Deployment + Service'),
    (1, '8.2',   'Apply Commands',                           'kubectl apply order and verification'),
    (1, '8.3',   'Access URLs (NodePort)',                   'Dashboard :30090 · Request Service :30001'),
    (0, '9',     'Technology Stack Summary',                 'Full layer-by-layer technology table'),
]

toc_tbl = doc.add_table(rows=len(toc_entries), cols=2)
toc_tbl.style = 'Table Grid'

for i, (indent, num, title, desc) in enumerate(toc_entries):
    row  = toc_tbl.rows[i]
    fill = 'FFFFFF' if indent == 0 else 'F6F8FA'
    c0, c1 = row.cells[0], row.cells[1]
    shade_cell(c0, fill); shade_cell(c1, fill)
    c0.width = Inches(3.2); c1.width = Inches(3.7)

    p0 = c0.paragraphs[0]
    p0.paragraph_format.left_indent = Inches(0.25 * indent)
    if indent == 0:
        rn2 = p0.add_run(f'{num}  {title}')
        rn2.bold = True; rn2.font.size = Pt(10); rn2.font.color.rgb = NAVY
    else:
        rn2 = p0.add_run(f'{num}  {title}')
        rn2.font.size = Pt(9.5); rn2.font.color.rgb = BLACK

    p1 = c1.paragraphs[0]
    rd = p1.add_run(desc)
    rd.font.size = Pt(9); rd.italic = True; rd.font.color.rgb = DGREY

doc.add_page_break()

# ══════════════════════════════════════════════════════════════════════════════
#  PART 1 — FOUR LINES
# ══════════════════════════════════════════════════════════════════════════════
add_heading('Part 1 — Principle & Service Table')
add_heading('The Four Lines', level=2)

four_lines = [
    ('1. Principle',
     'Single Responsibility — every microservice owns exactly one concern, one data store, '
     'and one API contract. No service may read or write another service\'s database.'),
    ('2. Why it matters for this domain',
     'DeployPulse is a deployment-governance platform where correctness and auditability are '
     'non-negotiable. If validation logic lived inside the approval service, a rules-engine bug '
     'would silently corrupt audit records too; a monolith failure would take every capability '
     'offline simultaneously. Separating concerns means a broken notification channel can never '
     'block an approval, and an auditor can trust the audit store because only one service ever '
     'writes to it.'),
    ('3. Where it is implemented',
     'request_service owns the HTTP API and request lifecycle (SQLite requests.db); '
     'validation_service enforces freeze-window and service-lock rules via gRPC (stateless); '
     'approval_service routes auto/manual decisions via the outbox pattern (SQLite approval.db); '
     'audit_service records every event to a tamper-evident log (SQLite audit.db); '
     'notification_service delivers developer alerts (stateless RabbitMQ consumer).'),
    ('4. How it is demonstrated',
     'Run "docker compose up --build", then kill the notification container '
     '(docker stop deploypulse-notification_service-1). '
     'Deployment requests continue to flow, approval decisions still work, and audit records are '
     'still written. Only notifications degrade — proving that failure is contained to the '
     'single service that owns that concern.'),
]

for label, text in four_lines:
    p = doc.add_paragraph()
    p.paragraph_format.space_before = Pt(6)
    p.paragraph_format.space_after  = Pt(4)
    p.paragraph_format.left_indent  = Inches(0.2)
    r1 = p.add_run(label + '  ')
    r1.bold = True; r1.font.color.rgb = NAVY; r1.font.size = Pt(11)
    r2 = p.add_run(text)
    r2.font.size = Pt(10.5)

doc.add_paragraph()
add_heading('Service Table', level=2)

add_table(
    headers=['Service', 'Single Responsibility', 'Own Data Store', 'Documented API', '/health Endpoint'],
    rows=[
        ['request_service',
         'Accepts deployment requests, enforces RBAC, drives the state machine SUBMITTED → COMPLETED',
         'SQLite requests.db\n(requests, status_history, freeze_windows, service_locks)',
         'REST — FastAPI Swagger at /docs',
         'GET /health → {"status":"ok"}'],
        ['validation_service',
         'Checks freeze windows, service-conflict locks, and SAP landscape prerequisites',
         'Stateless — rules loaded from env vars at startup',
         'gRPC — ValidationService/ValidateDeployment + standard gRPC Health protocol',
         'gRPC grpc.health.v1.Health/Check'],
        ['approval_service',
         'Auto-approves non-production; routes production to manual approval; publishes via outbox pattern',
         'SQLite approval.db\n(decisions, outbox)',
         'AMQP consumer on approval_queue; publishes to deploypulse.events topic exchange',
         'GET /health (port 8080) → {"status":"ok"}'],
        ['audit_service',
         'Persists a tamper-evident record of every deployment event',
         'SQLite audit.db\n(audit_log)',
         'AMQP consumer on audit.events queue',
         'GET /health (port 8081) → {"status":"ok"}'],
        ['notification_service',
         'Delivers developer alerts (simulates email/Slack) for every deployment event',
         'Stateless — no persistence needed',
         'AMQP consumer on notification.events queue',
         'GET /health (port 8082) → {"status":"ok"}'],
    ],
    col_widths=[1.4, 1.65, 1.5, 1.5, 1.35],
)

doc.add_page_break()

# ══════════════════════════════════════════════════════════════════════════════
#  ARCHITECTURE
# ══════════════════════════════════════════════════════════════════════════════
add_heading('System Architecture')

add_heading('Service Interaction Diagram', level=2)
add_code(
"""  Browser / curl
       │  REST (HTTP)
       └──────────────► request_service :8001 (FastAPI)
                              │                    │
                 gRPC (sync)  │                    │  AMQP (async)
                 + Circuit    │                    ▼
                  Breaker     │          ┌──────────────────────┐
                              ▼          │       RabbitMQ       │
                   validation_service    │  Exchanges:          │
                       :50051 (gRPC)     │  • deploypulse.events│
                                         │    (topic fan-out)   │
                   • Freeze windows      │  • deploypulse.dlx   │
                   • Service locks       │    (dead-letter)     │
                   • Landscape checks    │                      │
                   • gRPC Health         │  Queues:             │
                                         │  • approval_queue    │
                                         │  • audit.events      │
                                         │  • notification.evts │
                                         │  • *.dlq (DLQ)       │
                                         └──┬──────────┬────────┘
                                            │          │
                              approval_queue│          │ deploypulse.events
                                            ▼          ▼
                                   approval_svc    ┌──────┐  ┌───────┐
                                   • Auto-approve  │audit │  │notify │
                                   • Outbox        │ _svc │  │ _svc  │
                                     pattern ──────►      │  │       │
                                                   └──────┘  └───────┘
                   dashboard :8090 (nginx static)
                   • SSE EventSource → /v1/events
                   • RBAC: developer / approver / admin"""
)

add_heading('Deployment State Machine', level=2)
add_code(
"""SUBMITTED
    │
    ▼
VALIDATING ──(fail)──► VALIDATION_FAILED
    │
    ├─(production)──► PENDING_MANUAL_APPROVAL ──(approve)──► APPROVED
    │                        │                   (reject)──► REJECTED
    │                        └──────────────────(cancel)───► CANCELLED
    │
    └─(non-prod)───► PENDING_APPROVAL ──(auto-approve)──► APPROVED
                           └─────────────────(cancel)────► CANCELLED

APPROVED ──► DEPLOYING ──(90%)──► COMPLETED
                        └─(10%)─► DEPLOYMENT_FAILED

Any live state ──► CANCELLED"""
)

doc.add_page_break()

# ══════════════════════════════════════════════════════════════════════════════
#  ARCHITECTURAL COMPONENTS
# ══════════════════════════════════════════════════════════════════════════════
add_heading('Architectural Components (minimum 2 required)')

add_heading('Component 1 — Message Queue (RabbitMQ)', level=2)
add_body(
    'Why asynchronous for approval / audit / notification:  approval decisions happen in the '
    'approver\'s own time — coupling the HTTP request to wait for a human is a design error. '
    'RabbitMQ decouples submission from every downstream consumer.',
    space_after=6,
)
bullets1 = [
    'Topic exchange  deploypulse.events  — fan-out to audit and notification independently',
    'Direct exchange  deploypulse.dlx  — dead-letter queue for every consumer; failed messages don\'t disappear',
    'Approval service uses the Outbox pattern: decision written atomically to SQLite, published by a background relay — crash-safe, no lost messages',
    'All queues are durable; RabbitMQ management UI at :15672',
]
for b in bullets1:
    add_bullet(b)

add_heading('Component 2 — Circuit Breaker (pybreaker)', level=2)
add_body(
    'Why:  The gRPC call to validation_service is on the critical path of every submission. '
    'Without a circuit breaker, if validation is down, every POST to /v1/requests would block '
    'for the full 5-second gRPC timeout, exhausting threads and cascading the outage to the '
    'entire request service. The circuit breaker makes failure fast and observable.',
    space_after=6,
)

add_table(
    headers=['Parameter', 'Value', 'Meaning'],
    rows=[
        ['fail_max',       '3',    'Open after 3 consecutive gRPC failures'],
        ['reset_timeout',  '30 s', 'Move to HALF-OPEN after 30 s; allow one test call through'],
    ],
    col_widths=[1.5, 1.0, 4.4],
)

add_body('Circuit state: CLOSED → (3 failures) → OPEN → (30 s) → HALF-OPEN → (success) → CLOSED', italic=True)
add_body('State is exposed at  GET /health/circuit-breaker  and included in  GET /health/detailed.', space_after=6)

add_heading('Service Communication — Justification', level=2)
add_body(
    'DeployPulse uses all three major communication patterns — REST, gRPC, and Message Queues — '
    'each chosen to match the nature of the interaction it carries. The key design axis is '
    'synchronous vs asynchronous: synchronous communication is used only where the caller '
    'genuinely needs an immediate answer; every other interaction is asynchronous to prevent '
    'coupling and cascading failures.',
    space_after=10,
)

add_heading('1. REST (HTTP) — Synchronous, Human-Facing', level=3)
add_body(
    'Used for: Browser / curl → request_service and request_service → Dashboard (SSE).\n\n'
    'REST is the natural choice for human-facing APIs. It is universally supported by browsers, '
    'easy to explore via Swagger UI, and maps cleanly to CRUD operations (POST to submit a request, '
    'GET to list requests, PATCH to approve). HTTP status codes (200, 422, 503) communicate outcomes '
    'without a separate protocol layer. No schema compilation step is needed, so front-end developers '
    'can iterate quickly.\n\n'
    'SSE extension: The dashboard subscribes to GET /v1/events (Server-Sent Events) — a lightweight '
    'REST-compatible stream that pushes real-time updates without polling. Unlike WebSockets, SSE is '
    'unidirectional and works over standard HTTP/1.1, requiring no special proxy configuration.',
    space_after=8,
)

add_heading('2. gRPC — Synchronous, Service-to-Service', level=3)
add_body(
    'Used for: request_service → validation_service.\n\n'
    'Validation is on the critical path of every deployment submission — the developer must receive '
    'an instant pass/fail decision before the request can be queued. This mandates synchronous '
    'communication. gRPC is preferred over REST for three reasons:\n\n'
    '• Schema contract: ValidationRequest/ValidationResponse messages are defined in '
    'proto/validation.proto. Both sides compile from the same proto file, so a breaking change is '
    'caught at compile time, not at runtime.\n\n'
    '• Performance: Protobuf serialisation is faster and smaller than JSON for structured data '
    'passed at high frequency.\n\n'
    '• Built-in health protocol: gRPC ships a standard grpc.health.v1.Health/Check RPC; Kubernetes '
    'readiness probes use it directly without any custom health endpoint.\n\n'
    'The gRPC call is wrapped in a Circuit Breaker (pybreaker, fail_max=3, reset_timeout=30 s). '
    'If validation_service goes down, the circuit opens and returns HTTP 503 immediately — '
    'preventing the 5-second gRPC timeout from blocking request_service threads and cascading '
    'the failure.',
    space_after=8,
)

add_heading('3. Message Queue (AMQP / RabbitMQ) — Asynchronous, Event-Driven', level=3)
add_body(
    'Used for: request_service → approval_service → audit_service + notification_service.\n\n'
    'Once a deployment request passes validation and is persisted, every downstream action '
    '(manual approval, audit logging, developer notification) is asynchronous by nature:\n\n'
    '• A human approver acts in their own time — blocking the HTTP request to wait for approval '
    'would be a design error.\n\n'
    '• Audit and notification must not be on the critical path. If the notification service is down, '
    'it must not prevent approvals from being processed.\n\n'
    '• Fan-out without coupling: a single approval event needs to reach both audit_service and '
    'notification_service. A topic exchange delivers it to all bound queues independently — adding '
    'a new consumer requires zero changes to the publisher.\n\n'
    'Exchange topology:\n'
    '• deploypulse.events — topic exchange; routes events by routing key '
    '(deployment.approved, deployment.rejected, etc.)\n'
    '• approval_queue — direct queue; request_service sends submitted requests here for '
    'approval_service to process\n'
    '• deploypulse.dlx — Dead-Letter Exchange; failed messages are routed here after max retries, '
    'preventing silent data loss\n\n'
    'Outbox pattern: approval_service writes the decision and the outgoing event to its own SQLite '
    'database atomically in a single transaction. A background relay thread then publishes from the '
    'outbox to RabbitMQ. This prevents the classic "wrote to DB but crashed before publishing" '
    'message-loss scenario.',
    space_after=10,
)

add_heading('Summary', level=3)
add_table(
    headers=['Interaction', 'Type', 'Sync / Async', 'Reason'],
    rows=[
        ['Browser → request_service',         'REST (HTTP)',    'Synchronous',       'Human-facing CRUD API; instant response required; easy to test with Swagger'],
        ['request_service → validation_service', 'gRPC',       'Synchronous',       'Pass/fail on critical path; schema contract; circuit breaker prevents cascade on failure'],
        ['request_service → approval_queue',  'AMQP direct',   'Asynchronous',      'Approval is human-driven; decouples submission from approval timing'],
        ['approval_service → deploypulse.events', 'AMQP topic','Asynchronous',      'Fan-out to audit and notification independently; adding consumers needs zero publisher changes'],
        ['approval_service → SQLite outbox',  'Outbox pattern','Asynchronous',      'Atomic write + publish prevents lost messages on crash'],
        ['request_service → Dashboard',       'SSE /v1/events','Asynchronous push', 'Real-time updates without polling; works over standard HTTP; no WebSocket complexity'],
    ],
    col_widths=[1.8, 1.2, 1.2, 2.7],
)

doc.add_page_break()

# ══════════════════════════════════════════════════════════════════════════════
#  RUNNING APPLICATION — SCREENSHOTS
# ══════════════════════════════════════════════════════════════════════════════
add_heading('Application Screenshots')
add_body(
    'Start the application with:  docker compose up --build  — wait ~30 s for all services to '
    'become healthy, then capture the pages below.',
    italic=True, color=DGREY, space_after=10,
)

shots = [
    ('1. Dashboard — Login Page',
     'http://localhost:8090/login.html',
     'Open in browser → capture the full login page with username/password fields'),
    ('2. Dashboard — Main View (developer role)',
     'http://localhost:8090  (login: developer / dev2024)',
     'Log in as developer → capture the sidebar layout showing stat cards and the requests table with real-time SSE updates'),
    ('3. Dashboard — Approver View',
     'http://localhost:8090  (login: approver / approver2024)',
     'Log in as approver → capture the Pending Approval tab with Approve / Reject buttons on production requests'),
    ('4. Request Service — Swagger UI',
     'http://localhost:8001/docs',
     'Capture the full OpenAPI Swagger UI showing all endpoint groups: ops, auth, events, requests, approval, admin'),
    ('5. Submitting a Dev Request (auto-approved)',
     'POST /v1/requests  environment="dev"',
     'Submit a dev-environment request in Swagger or curl and capture the 201 response showing rfc_number and PENDING_APPROVAL → COMPLETED'),
    ('6. Production Request — Pending Manual Approval',
     'POST /v1/requests  environment="production"',
     'Submit a production request and capture the PENDING_MANUAL_APPROVAL status, then capture the approver approving it'),
    ('7. Admin — Freeze Window & Lock Management',
     'http://localhost:8090  (login: admin / admin123)',
     'Capture the Admin tab showing freeze windows and service locks'),
    ('8. Validation Failed — Freeze Window Active',
     'POST /v1/requests  → 422 VALIDATION_FAILED',
     'Add a freeze window covering the current hour, then submit a production request and capture the 422 response with freeze-window reason'),
    ('9. Health & Stats Endpoints',
     'http://localhost:8001/health/detailed  and  http://localhost:8001/v1/stats',
     'Capture both JSON responses showing all checks green and the circuit breaker state'),
    ('10. RabbitMQ Management UI',
     'http://localhost:15672  (deploypulse / deploypulse_secret)',
     'Capture the Queues tab showing all queues (approval_queue, audit.events, notification.events, DLQs) with message rates'),
]

for title, url, instructions in shots:
    add_heading(title, level=2)
    add_body(url, italic=True, color=NAVY, space_after=4)
    add_screenshot_box(title.split('.', 1)[1].strip(), instructions)

doc.add_page_break()

# ══════════════════════════════════════════════════════════════════════════════
#  API EVIDENCE
# ══════════════════════════════════════════════════════════════════════════════
add_heading('API Evidence')

add_heading('Health Check  —  GET /health', level=2)
add_code(
"""$ curl http://localhost:8001/health
{
  "status": "ok",
  "service": "request_service",
  "timestamp": "2026-12-03T10:00:00Z"
}"""
)

add_heading('Detailed Health  —  GET /health/detailed', level=2)
add_code(
"""$ curl http://localhost:8001/health/detailed
{
  "status": "ok",
  "checks": {
    "sqlite":             { "status": "ok", "total_requests": 12 },
    "rabbitmq":           { "status": "ok" },
    "validation_service": { "status": "ok" }
  },
  "circuit_breaker": {
    "name": "validation_service",
    "state": "closed",
    "fail_counter": 0
  },
  "timestamp": "2026-12-03T10:00:00Z"
}"""
)

add_heading('Circuit Breaker Status  —  GET /health/circuit-breaker', level=2)
add_code(
"""$ curl http://localhost:8001/health/circuit-breaker
{
  "name": "validation_service",
  "state": "closed",
  "fail_counter": 0,
  "timestamp": "2026-12-03T10:00:00Z"
}"""
)

add_heading('Submit a Deployment Request  —  POST /v1/requests', level=2)
add_code(
"""$ curl -s -X POST http://localhost:8001/v1/requests \\
    -H "Content-Type: application/json" \\
    -H "X-DP-User: developer" -H "X-DP-Role: developer" \\
    -d '{"service_name":"order-service","environment":"dev","version":"1.2.3","requester":"dev"}'

{
  "request_id":   "3f8a1b2c-...",
  "rfc_number":   "RFC-2026-000001",
  "service_name": "order-service",
  "environment":  "dev",
  "version":      "1.2.3",
  "requester":    "developer",
  "notes":        "",
  "is_emergency": false,
  "status":       "PENDING_APPROVAL",
  "created_at":   "2026-12-03T10:01:00Z"
}"""
)

add_heading('Stats  —  GET /v1/stats', level=2)
add_code(
"""$ curl http://localhost:8001/v1/stats
{
  "total": 12,
  "by_status": {
    "COMPLETED":               7,
    "PENDING_MANUAL_APPROVAL": 2,
    "VALIDATION_FAILED":       1,
    "DEPLOYING":               2
  },
  "by_environment": { "dev": 5, "qa": 3, "staging": 2, "production": 2 },
  "top_services": { "order-service": 4, "auth-service": 3, "inventory-svc": 2 }
}"""
)

add_heading('Consumer Service Health Endpoints', level=2)
add_code(
"""$ curl http://localhost:8080/health     # approval_service
{ "status": "ok", "service": "approval_service" }

$ curl http://localhost:8081/health     # audit_service
{ "status": "ok", "service": "audit_service" }

$ curl http://localhost:8082/health     # notification_service
{ "status": "ok", "service": "notification_service" }"""
)

doc.add_page_break()

# ══════════════════════════════════════════════════════════════════════════════
#  FAILURE DEMONSTRATIONS
# ══════════════════════════════════════════════════════════════════════════════
add_heading('Failure Demonstrations')

add_heading('1. Circuit Breaker — validation_service goes down', level=2)
add_body(
    'This demonstrates the circuit breaker tripping when a dependent service fails and the '
    'automatic fallback: the 4th request receives HTTP 503 immediately instead of waiting for '
    'a 5-second gRPC timeout.',
    space_after=6,
)
add_code(
"""# Step 1 — verify circuit is CLOSED
$ curl http://localhost:8001/health/circuit-breaker
{"state": "closed", "fail_counter": 0}

# Step 2 — kill validation_service to simulate a crash
$ docker stop deploypulse-validation_service-1

# Step 3 — submit 3 requests (each gRPC call fails and increments the counter)
$ for i in 1 2 3; do
    curl -s -X POST http://localhost:8001/v1/requests \\
      -H "Content-Type: application/json" \\
      -H "X-DP-User: developer" -H "X-DP-Role: developer" \\
      -d '{"service_name":"svc","environment":"dev","version":"1.0","requester":"dev"}'
  done
# → Each returns 503: "Validation service unavailable"

# Step 4 — 4th request returns 503 IMMEDIATELY (circuit is now OPEN)
$ curl -X POST http://localhost:8001/v1/requests ...
{
  "detail": "Validation service unavailable (circuit breaker open) — too many recent failures, retry in 30 s"
}

# Step 5 — confirm circuit is OPEN
$ curl http://localhost:8001/health/circuit-breaker
{"state": "open", "fail_counter": 3}

# Step 6 — restart validation_service, wait 30 s for reset_timeout, circuit closes
$ docker start deploypulse-validation_service-1
$ sleep 30
$ curl http://localhost:8001/health/circuit-breaker
{"state": "closed", "fail_counter": 0}"""
)
add_screenshot_box(
    'Circuit Breaker — OPEN state (fail_counter: 3)',
    'Capture terminal showing: (a) the "open" state after 3 failures, and '
    '(b) the 503 "circuit breaker open" message on the 4th request.'
)

add_heading('2. Kubernetes Self-Healing — pod restart', level=2)
add_body(
    'Kill a pod and show Kubernetes automatically scheduling a replacement. '
    'The restartPolicy: Always on every Deployment and the liveness/readiness probes '
    'guarantee the pod is rescheduled immediately.',
    space_after=6,
)
add_code(
"""# Step 1 — confirm all pods are Running
$ kubectl get pods -n deploypulse
NAME                                   READY   STATUS    RESTARTS   AGE
audit-service-7d9b6c4f8-xkrpq         1/1     Running   0          3m
approval-service-6f8d5b9c7-pqrst      1/1     Running   0          3m
notification-service-5c7f4d8b6-mnopq  1/1     Running   0          3m
rabbitmq-7c9f5b4d6-abcde              1/1     Running   0          4m
request-service-8b6c4f9d7-vwxyz       1/1     Running   0          3m
validation-service-4d7c5b8f6-ghijk    1/1     Running   0          3m

# Step 2 — DELETE the notification-service pod (simulates a crash)
$ kubectl delete pod -n deploypulse -l app=notification-service
pod "notification-service-5c7f4d8b6-mnopq" deleted

# Step 3 — Kubernetes IMMEDIATELY schedules a replacement (watch mode)
$ kubectl get pods -n deploypulse -w
notification-service-5c7f4d8b6-mnopq  1/1  Terminating  0  3m12s
notification-service-5c7f4d8b6-lmnop  0/1  Pending      0  0s
notification-service-5c7f4d8b6-lmnop  0/1  Running      0  3s
notification-service-5c7f4d8b6-lmnop  1/1  Running      0  15s
# → Self-healing complete. Deployment requests were unaffected throughout."""
)
add_screenshot_box(
    'kubectl get pods -w — Terminating → Running',
    'Run the commands above against minikube / kind / Docker Desktop Kubernetes. '
    'Capture the watch output showing the Terminating → Running transition.'
)

doc.add_page_break()

# ══════════════════════════════════════════════════════════════════════════════
#  DOCKER
# ══════════════════════════════════════════════════════════════════════════════
add_heading('Docker — Containerisation')

add_heading('Before & After Docker', level=2)
add_table(
    headers=['Without Docker', 'With Docker'],
    rows=[
        ['Install Python 3.11, pip, grpcio, pika, pybreaker, RabbitMQ, nginx on every machine — different OS, version drift',
         'docker compose up --build — one command on any machine; all versions pinned in Dockerfiles'],
        ['Manage five separate process supervisors (systemd/supervisord), log files, restart policies',
         'restart: unless-stopped in Compose; docker compose logs -f tails all services at once'],
        ['Service discovery requires manual /etc/hosts editing or external DNS',
         'Docker Compose DNS: services reach each other by service name (rabbitmq, validation_service)'],
        ['Dependency startup order is manual — developer must start RabbitMQ before the consumers',
         'depends_on: rabbitmq: condition: service_healthy — Compose waits for the healthcheck to pass'],
        ['SQLite files scattered across filesystem; backups are manual',
         'Named Docker volumes (request_data, audit_data, approval_data); data persists across restarts'],
        ['Pushing to production requires manual install scripts; "works on my machine" is a real risk',
         'Same image pushed to registry is pulled and run identically in Kubernetes'],
    ],
    col_widths=[3.0, 3.9],
)

add_heading('Dockerfile Base Image Justification', level=2)
add_table(
    headers=['Service', 'Base Image', 'Justification'],
    rows=[
        ['request_service',      'python:3.11-slim', 'FastAPI + grpcio + pika; slim variant: ~50 MB smaller, reduced attack surface'],
        ['validation_service',   'python:3.11-slim', 'Stateless gRPC server only — no extra OS packages needed'],
        ['approval_service',     'python:3.11-slim', 'pika consumer + SQLite — SQLite is in Python stdlib'],
        ['audit_service',        'python:3.11-slim', 'Same as approval_service'],
        ['notification_service', 'python:3.11-slim', 'Stateless pika consumer — smallest possible footprint'],
        ['dashboard',            'nginx:alpine',     'Static HTML files only — nginx:alpine is ~6 MB; no Python runtime needed'],
    ],
    col_widths=[1.6, 1.6, 3.7],
)

add_heading('Push Images to Registry', level=2)
add_code(
"""# Build all images (image: tags already set in docker-compose.yml)
$ docker compose build

# Log in to Docker Hub
$ docker login

# Push all images (replace 'deploypulse' with your Docker Hub username)
$ docker compose push

# Or push individually:
$ docker push deploypulse/request-service:latest
$ docker push deploypulse/validation-service:latest
$ docker push deploypulse/approval-service:latest
$ docker push deploypulse/notification-service:latest
$ docker push deploypulse/audit-service:latest
$ docker push deploypulse/dashboard:latest"""
)

add_screenshot_box(
    'docker compose up --build — all services healthy',
    'Run docker compose up --build. Once all containers show "healthy", capture: '
    '(a) the terminal output showing all 7 services started, and '
    '(b) docker compose ps with STATUS = "Up (healthy)" for every service.'
)

doc.add_page_break()

# ══════════════════════════════════════════════════════════════════════════════
#  KUBERNETES
# ══════════════════════════════════════════════════════════════════════════════
add_heading('Kubernetes Deployment')

add_heading('Manifest Structure (k8s/ directory)', level=2)
add_table(
    headers=['File', 'Contents'],
    rows=[
        ['k8s/namespace.yaml',           'Namespace deploypulse — isolates all resources'],
        ['k8s/configmap.yaml',           'ConfigMap (non-secret env vars) + Secret (passwords, RABBITMQ_URL)'],
        ['k8s/pvcs.yaml',                'PersistentVolumeClaims: request_data (1 Gi), approval_data (500 Mi), audit_data (1 Gi), rabbitmq_data (2 Gi)'],
        ['k8s/rabbitmq.yaml',            'Deployment + ClusterIP Service — liveness/readiness probes on rabbitmq-diagnostics ping'],
        ['k8s/validation-service.yaml',  'Deployment + ClusterIP Service — gRPC health protocol probes'],
        ['k8s/request-service.yaml',     'Deployment + NodePort Service (30001) — HTTP liveness on /health, readiness on /ready'],
        ['k8s/approval-service.yaml',    'Deployment + ClusterIP — HTTP health probe on port 8080'],
        ['k8s/notification-service.yaml','Deployment + ClusterIP — HTTP health probe on port 8082'],
        ['k8s/audit-service.yaml',       'Deployment + ClusterIP — HTTP health probe on port 8081'],
        ['k8s/dashboard.yaml',           'Deployment + NodePort Service (30090) — nginx /index.html probe'],
    ],
    col_widths=[2.4, 4.5],
)

add_heading('Apply Commands', level=2)
add_code(
"""kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/pvcs.yaml
kubectl apply -f k8s/rabbitmq.yaml
kubectl apply -f k8s/validation-service.yaml
kubectl apply -f k8s/request-service.yaml
kubectl apply -f k8s/approval-service.yaml
kubectl apply -f k8s/notification-service.yaml
kubectl apply -f k8s/audit-service.yaml
kubectl apply -f k8s/dashboard.yaml

# Verify
kubectl get pods     -n deploypulse
kubectl get services -n deploypulse"""
)

add_heading('Access URLs (NodePort)', level=2)
add_table(
    headers=['URL', 'Service'],
    rows=[
        ['http://<node-ip>:30090',       'Dashboard'],
        ['http://<node-ip>:30001/docs',  'Request Service Swagger UI'],
        ['http://<node-ip>:30001/health','Request Service health check'],
    ],
    col_widths=[3.0, 3.9],
)

add_screenshot_box(
    'kubectl get pods -n deploypulse',
    'After applying all manifests on a Kubernetes cluster (minikube / kind / Docker Desktop), '
    'capture kubectl get pods -n deploypulse and kubectl get services -n deploypulse '
    'showing all pods in Running state.'
)

doc.add_page_break()

# ══════════════════════════════════════════════════════════════════════════════
#  TECH STACK
# ══════════════════════════════════════════════════════════════════════════════
add_heading('Technology Stack Summary')
add_table(
    headers=['Layer', 'Technology', 'Purpose'],
    rows=[
        ['REST API',           'Python + FastAPI + uvicorn',   'request_service HTTP endpoints with Swagger docs'],
        ['Synchronous RPC',    'gRPC + protobuf',              'validation_service — schema-bound, typed, low-latency'],
        ['Message Queue',      'RabbitMQ (pika)',               'Async fan-out for approval, audit, notification'],
        ['Circuit Breaker',    'pybreaker',                    'Protects request_service from validation_service outage'],
        ['Rate Limiting',      'slowapi',                      'Per-IP rate limiting on POST /v1/requests'],
        ['Real-time push',     'Server-Sent Events (SSE)',     '/v1/events endpoint → dashboard live updates'],
        ['Databases',          'SQLite (WAL mode)',             'One per stateful service; volumes for persistence'],
        ['Outbox Pattern',     'SQLite + background thread',   'Crash-safe event publishing in approval_service'],
        ['Dashboard',          'HTML + nginx + vanilla JS',    'RBAC UI with developer/approver/admin roles'],
        ['Containerisation',   'Docker + Docker Compose',      'Local development, CI, single-command deployment'],
        ['Orchestration',      'Kubernetes (10 manifests)',     'Production deployment with self-healing + probes'],
        ['Load Testing',       'Locust',                       'locustfile.py for submission flood testing'],
    ],
    col_widths=[1.6, 2.0, 3.3],
)

# ══════════════════════════════════════════════════════════════════════════════
#  SAVE
# ══════════════════════════════════════════════════════════════════════════════
out = '/Users/I578363/Downloads/deploypulse/REPORT.docx'
doc.save(out)
print(f'Saved → {out}')
