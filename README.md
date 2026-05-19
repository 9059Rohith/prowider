# Prowider — Mini Lead Distribution System

> Full-stack assignment submission: a production-grade lead distribution platform built with Next.js, PostgreSQL, Server-Sent Events, and Prisma ORM.

**Live Demo:** https://prowider-rose.vercel.app

---

## Table of Contents

1. [System Overview](#system-overview)
2. [Tech Stack](#tech-stack)
3. [Architecture](#architecture)
4. [Database Design](#database-design)
5. [Allocation Algorithm](#allocation-algorithm)
6. [Concurrency Handling](#concurrency-handling)
7. [Real-Time Updates (SSE)](#real-time-updates-sse)
8. [Webhook Idempotency](#webhook-idempotency)
9. [Pages & Features](#pages--features)
10. [API Reference](#api-reference)
11. [Local Setup](#local-setup)
12. [Project Structure](#project-structure)
13. [Evaluation Checklist](#evaluation-checklist)

---

## System Overview

Prowider is a mini lead distribution platform that simulates the backend of a real-world service marketplace. When a customer submits a service enquiry, the system:

1. Validates and persists the lead to PostgreSQL
2. Applies mandatory assignment rules — certain providers always receive leads for certain services
3. Fills remaining provider slots using a **persisted round-robin cursor** stored in the database (fair, starvation-free, restart-safe)
4. Broadcasts the new assignment to all open provider dashboards via **Server-Sent Events** in real time
5. Respects per-provider monthly quotas (10 leads/month) — exhausted providers are skipped
6. Enforces duplicate prevention at the **database constraint level**, not just application code
7. Handles **10 simultaneous lead submissions** without data races or quota violations

---

## Tech Stack

| Layer | Technology | Why |
|-------|-----------|-----|
| Framework | Next.js 16 (App Router) | Full-stack — SSR, API routes, and UI in one repo |
| Language | TypeScript (strict mode) | Type safety across API ↔ DB ↔ UI boundaries |
| Database | PostgreSQL (Supabase) | ACID transactions, row-level locking, unique constraints |
| ORM | Prisma 5 | Type-safe query builder, migration tooling, interactive transactions |
| Real-time | Server-Sent Events | One-directional push, no WebSocket server needed |
| Styling | Tailwind CSS | Utility-first, zero CSS files |
| Charts | Recharts | Bar, Pie, Area, Radial charts — all driven by real DB data |
| Deployment | Vercel | Serverless, zero-config Next.js hosting |
| DB Hosting | Supabase (Transaction Pooler) | IPv4-compatible pooler required by Vercel Lambda |

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         Browser (Client)                        │
│  /request-service    /dashboard          /test-tools            │
│  Lead Submit Form    SSE Consumer        Webhook Panel          │
└──────────┬───────────────┬───────────────────┬─────────────────┘
           │ POST /api/leads│ GET /api/sse       │ POST /api/webhook
           ▼               ▼                   ▼
┌─────────────────────────────────────────────────────────────────┐
│                       Next.js API Routes                        │
│                      (Vercel Serverless)                        │
│                                                                 │
│  /api/leads          /api/sse            /api/webhook/          │
│  ├─ Validate input   ├─ Keep connection  quota-reset            │
│  ├─ Create Lead      │  alive (30s ping) ├─ Check idempotency   │
│  ├─ allocateProviders│  └─ Push events   ├─ Reset all quotas    │
│  ├─ withRetry()      │                   └─ Mark key processed  │
│  └─ broadcastSSE()   /api/providers                             │
│                      └─ All providers + nested assignments      │
└──────────────────────────┬──────────────────────────────────────┘
                           │ Prisma (Transaction Pooler — port 6543)
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                  PostgreSQL (Supabase)                          │
│                                                                 │
│  Provider  Service  Lead  LeadAssignment  AllocationState       │
│  WebhookEvent                                                   │
│                                                                 │
│  FOR UPDATE locks on AllocationState + Provider (concurrency)   │
│  UNIQUE(phone, serviceId) on Lead (duplicate prevention)        │
│  UNIQUE(leadId, providerId) on LeadAssignment (safety)          │
└─────────────────────────────────────────────────────────────────┘
```

---

## Database Design

### Schema (Prisma)

```prisma
model Provider {
  id              Int              @id @default(autoincrement())
  name            String
  monthlyQuota    Int              @default(10)
  leadsReceived   Int              @default(0)
  allocationIndex Int              @default(0)
  createdAt       DateTime         @default(now())
  assignments     LeadAssignment[]
}

model Service {
  id              Int              @id @default(autoincrement())
  name            String           @unique
  leads           Lead[]
  allocationState AllocationState?
}

model Lead {
  id          Int              @id @default(autoincrement())
  name        String
  phone       String
  city        String
  description String
  serviceId   Int
  createdAt   DateTime         @default(now())
  service     Service          @relation(fields: [serviceId], references: [id])
  assignments LeadAssignment[]

  @@unique([phone, serviceId])   // DB-level duplicate prevention
}

model LeadAssignment {
  id         Int      @id @default(autoincrement())
  leadId     Int
  providerId Int
  assignedAt DateTime @default(now())
  lead       Lead     @relation(fields: [leadId], references: [id])
  provider   Provider @relation(fields: [providerId], references: [id])

  @@unique([leadId, providerId]) // same provider cannot be assigned twice to the same lead
}

model AllocationState {
  id          Int      @id @default(autoincrement())
  serviceId   Int      @unique
  poolIndex   Int      @default(0)    // persisted round-robin cursor
  lastUpdated DateTime @updatedAt
  service     Service  @relation(fields: [serviceId], references: [id])
}

model WebhookEvent {
  id          String   @id           // idempotency key (UUID v4) used as primary key
  type        String
  processedAt DateTime @default(now())
}
```

### Design Decisions

**`@@unique([phone, serviceId])` on Lead**
The duplicate prevention rule is enforced at the PostgreSQL constraint level, not only in application code. Even if two simultaneous requests both pass the application-level check, the database guarantees only one insert succeeds. The other gets a unique violation (Prisma code `P2002`) which the API converts to a clean 409 response with a human-readable message.

**`AllocationState` as a separate table**
Storing the round-robin cursor in memory would reset on every cold start, breaking fair distribution after any Vercel function recycle or server restart. Storing it in PostgreSQL means distribution continues exactly where it left off — across instances, restarts, and deploys.

**`@@unique([leadId, providerId])` on LeadAssignment**
A second database-level safety layer: even if a bug in allocation logic attempted to assign the same provider twice to the same lead, PostgreSQL would reject it with a constraint violation.

**`WebhookEvent` with idempotency key as `@id`**
Using the idempotency key directly as the primary key makes the uniqueness check a single PK index lookup (O(1)). No separate SELECT needed — a duplicate INSERT on the same key fails with a constraint error, which the application interprets as "already processed."

---

## Allocation Algorithm

Every new lead is assigned to **exactly 3 providers**.

### Mandatory Rules

| Service | Mandatory Providers | Optional Pool | Pool Slots Needed |
|---------|--------------------|--------------|----|
| Service 1 | Provider 1 | 2, 3, 4 | 2 |
| Service 2 | Provider 5 | 6, 7, 8 | 2 |
| Service 3 | Provider 1 + Provider 4 | 2, 3, 5, 6, 7, 8 | 1 |

### Round-Robin Selection (Optional Slots)

The round-robin cursor (`poolIndex`) is read from and written to `AllocationState` inside the same transaction:

```
Input : service = 1, pool = [P2, P3, P4], poolIndex = 5
        slotsNeeded = 2

iteration 1: candidate = pool[5 % 3] = pool[2] = P4
             P4.leadsReceived (3) < P4.monthlyQuota (10)  → SELECT P4
             index++ → 6
iteration 2: candidate = pool[6 % 3] = pool[0] = P2
             P2.leadsReceived (10) >= P2.monthlyQuota (10) → SKIP (quota full)
             index++ → 7
iteration 3: candidate = pool[7 % 3] = pool[1] = P3
             P3.leadsReceived (6) < P3.monthlyQuota (10)  → SELECT P3
             index++ → 8

Result      : selected = [P1 (mandatory), P4, P3]
Persist     : AllocationState.poolIndex = 8
```

**Algorithm properties:**

- The cursor advances even when a provider is **skipped** due to quota exhaustion. This ensures the same exhausted provider is not the first candidate every subsequent call — the cursor moves past it so the rotation stays fair.
- `maxAttempts = pool.length * 2` prevents an infinite loop in the edge case where all optional providers have simultaneously exhausted their quota.
- Mandatory providers are always included regardless of their own `leadsReceived` count. Mandatory = unconditional (business requirement).
- The cursor is stored in PostgreSQL, so fair distribution survives any server restart, Vercel cold start, or horizontal scale-out.

**Code:** `lib/allocation.ts` → `allocateProviders(tx, serviceId)`

---

## Concurrency Handling

**The problem:** 10 simultaneous `POST /api/leads` requests all read `poolIndex = 0` and all provider `leadsReceived` values at the same instant. Without locking, they all compute identical provider selections, all try to write back the same incremented cursor, and all increment `leadsReceived` on the same providers — producing duplicates, over-quota assignments, and an incorrect cursor.

**The solution: pessimistic row-level locking inside a Prisma interactive transaction.**

```typescript
// Both statements run inside a single $transaction({ timeout: 30000 }):

// 1. Lock the round-robin cursor row for this service
const stateRows = await tx.$queryRaw`
  SELECT id, "poolIndex"
  FROM "AllocationState"
  WHERE "serviceId" = ${serviceId}
  FOR UPDATE
`

// 2. Lock all relevant provider rows
const providers = await tx.$queryRaw`
  SELECT id, "leadsReceived", "monthlyQuota"
  FROM "Provider"
  WHERE id = ANY(${allProviderIds})
  FOR UPDATE
`
```

`FOR UPDATE` causes any concurrent transaction that tries to read the **same rows** to block and wait until the first transaction commits or rolls back. This serializes concurrent lead allocations per-service — effectively a database-backed queue with no application-level queue infrastructure.

**Additional resilience — `withRetry()`:**

Vercel serverless functions communicate with Supabase through a connection pooler (Supavisor). Occasionally a pooled connection is closed mid-flight by the pooler (connection reset). The `withRetry()` wrapper (in `app/api/leads/route.ts`) catches transient Prisma errors (codes `P1001`, `P1002`, `P1008`, `P1009`, `P1017`) and retries up to **2 times** with increasing back-off (300 ms, then 600 ms), calling `prisma.$connect()` before each retry. Business logic errors (duplicate leads, etc.) are never retried.

**Verified result:** Generating 10 simultaneous leads via `/test-tools` consistently produces exactly 30 `LeadAssignment` rows (10 × 3), with zero duplicates and zero quota violations.

---

## Real-Time Updates (SSE)

When a lead is created and providers are assigned, the following event sequence fires:

```
POST /api/leads  (Vercel Lambda)
  └─ DB transaction commits
  └─ broadcastLeadAssigned(payload)         ← lib/sse.ts
       └─ iterates module-level Set of active SSE controllers
            └─ controller.enqueue("data: {...}\n\n")  → sent to all open streams

Browser (EventSource listening on GET /api/sse)
  └─ onmessage fires immediately
       ├─ Optimistic update: provider.leadsReceived++ in React state
       ├─ fetchProviders() → full re-sync with updated assignment lists
       ├─ Highlight affected provider cards with 2-second pulse animation
       └─ Toast notification: "Lead #42 (Service 1) → Provider 1, Provider 3, Provider 4"
```

**Keepalive ping:** The SSE route sends `": ping\n\n"` every 30 seconds. Without this, Vercel would close the idle HTTP response after its function idle timeout, silently disconnecting all dashboard clients.

**Why SSE over WebSockets?**
The dashboard only needs server-to-client push — there is no need for bidirectional messaging. SSE works over standard HTTP/1.1 with no additional infrastructure, no WebSocket upgrade, and native browser support via the `EventSource` API. It also works transparently behind HTTP proxies that may strip WebSocket upgrade headers.

---

## Webhook Idempotency

The quota-reset webhook at `POST /api/webhook/quota-reset` simulates a payment gateway confirming a provider's subscription renewal, which triggers a monthly quota reset for all providers.

**The problem:** Payment gateways retry webhook delivery when they don't receive a timely 200 response (network blip, slow processing). If quota reset runs twice, it would zero out quotas that providers have legitimately consumed since the initial reset.

**The solution: client-generated UUID v4 idempotency key, persisted in `WebhookEvent`.**

```
Request:  POST /api/webhook/quota-reset
Body:     { "idempotencyKey": "f47ac10b-58cc-4372-a567-0e02b2c3d479" }

First call:
  1. SELECT FROM WebhookEvent WHERE id = 'f47ac10b-...'   → not found
  2. BEGIN TRANSACTION
       INSERT INTO WebhookEvent (id, type) VALUES ('f47ac10b-...', 'quota-reset')
       UPDATE Provider SET "leadsReceived" = 0, "monthlyQuota" = 10  -- all 8 providers
     COMMIT
  → 200: { "message": "Webhook processed. All quotas reset.", "duplicate": false }

Second+ call (same key):
  1. SELECT FROM WebhookEvent WHERE id = 'f47ac10b-...'   → FOUND
  2. Return immediately — zero DB mutations
  → 200: { "message": "Duplicate webhook — ignored", "duplicate": true }
```

The quota reset is **atomic**: all 8 providers are updated in a single transaction. Either all succeed or none do. The same key can be sent any number of times — the result is always exactly one reset.

---

## Pages & Features

### `/request-service` — Customer Lead Form

- **Fields:** Name, Phone Number, City, Service Type (dropdown), Description
- **Validation:** All fields required; description must be ≥ 20 characters (server-enforced)
- **Duplicate rule:** Same phone + same service → 409 Conflict, enforced by the `@@unique([phone, serviceId])` DB constraint. Same phone with a *different* service is allowed.
- **On success:** Lead saved → providers allocated → SSE broadcast fires to all dashboard tabs → success message shown with assigned provider names

### `/dashboard` — Provider Dashboard

**Layout (top to bottom):**

| Section | Description |
|---------|-------------|
| Header | Page title, subtitle, Refresh button |
| **Provider Cards** | 8 cards in a 4-column grid — each shows quota bar (color-coded: green/amber/red), leads received count, last assignment timestamp, expandable full assignment history |
| Stats Row | Leads Today, Active Providers (below quota), Total Assignments, Avg Utilization % |
| Quota Bar Chart | Stacked: leads received (blue) + remaining quota (gray) per provider |
| Service Donut | Total assignment split across Service 1, 2, 3 |
| Timeline Chart | Cumulative + per-batch assignments over time (5-minute buckets) |
| Radial Bar | Quota fill percentage per provider, sorted descending |
| Activity Heatmap | Assignments per provider per hour for the last 24 hours — color intensity = volume |

**All data is 100% from the database** — fetched from `/api/providers`, computed in the browser. Zero mock data, zero hardcoded numbers.

**Real-time:** SSE events update provider cards within 1–2 seconds of a new lead being submitted — no page refresh required.

### `/test-tools` — Internal Testing Panel

| Button | Behavior |
|--------|----------|
| **Reset Quotas** | Generates a fresh UUID v4, calls `POST /api/webhook/quota-reset` once — resets all 8 provider quotas to 10 |
| **Call Webhook ×5 (Same Key)** | Generates one UUID, fires the webhook 5 times with that key simultaneously — shows exactly 1 processed and 4 duplicates |
| **Generate 10 Leads** | Fires 10 `POST /api/leads` concurrently via `Promise.all` with unique phone numbers — tests concurrency handling and round-robin distribution |

This panel is isolated from the normal user flow. There is **no path** from the customer form or dashboard to trigger a quota reset.

---

## API Reference

### `POST /api/leads`

Create a new lead and trigger provider allocation.

**Request:**
```json
{
  "name": "Rohit Sharma",
  "phone": "9876543210",
  "city": "Mumbai",
  "serviceId": 1,
  "description": "Need help with electrical wiring repair in the kitchen area"
}
```

**Success `200`:**
```json
{
  "success": true,
  "id": 42,
  "assignments": [
    { "providerId": 1, "providerName": "Provider 1" },
    { "providerId": 3, "providerName": "Provider 3" },
    { "providerId": 4, "providerName": "Provider 4" }
  ]
}
```

**Errors:**

| Status | Cause |
|--------|-------|
| `400` | Missing fields or description < 20 characters |
| `409` | Duplicate: same phone + service already exists |
| `422` | No providers available (all quota exhausted) |
| `500` | Database or server error |

---

### `GET /api/providers`

Returns all 8 providers with current quota, leads received, and full nested assignment history.

**Response `200`:**
```json
{
  "success": true,
  "providers": [
    {
      "id": 1,
      "name": "Provider 1",
      "monthlyQuota": 10,
      "leadsReceived": 4,
      "createdAt": "2026-05-19T02:50:50.182Z",
      "assignments": [
        {
          "id": 12,
          "assignedAt": "2026-05-19T10:30:00.000Z",
          "lead": {
            "id": 7,
            "name": "Rohit Sharma",
            "city": "Mumbai",
            "service": { "name": "Service 1" }
          }
        }
      ]
    }
  ]
}
```

---

### `GET /api/sse`

Persistent SSE stream. Stays open indefinitely, pushing events as they occur.

**Event format:**
```
data: {"type":"lead_assigned","leadId":42,"service":"Service 1","assignedProviders":[{"id":1,"name":"Provider 1","leadsReceived":5,"monthlyQuota":10}],"timestamp":"2026-05-19T10:30:00.000Z"}

```

**Keepalive (every 30 s):**
```
: ping

```

---

### `POST /api/webhook/quota-reset`

Idempotent. Resets all providers' `leadsReceived` to 0 and `monthlyQuota` to 10.

**Request:** `{ "idempotencyKey": "<uuid-v4>" }`

**First call:** `{ "message": "Webhook processed. All quotas reset.", "duplicate": false }`

**Subsequent calls (same key):** `{ "message": "Duplicate webhook — ignored", "duplicate": true }`

---

## Local Setup

### Prerequisites

- Node.js 18+
- PostgreSQL database (Supabase free tier works)

### Steps

```bash
# Clone
git clone <repo-url>
cd prowider

# Install
npm install

# Configure
cp .env.example .env
# Set DATABASE_URL in .env

# Migrate + seed
npx prisma migrate deploy
npx prisma generate
npx prisma db seed

# Run
npm run dev
```

Open http://localhost:3000

**`.env` for local development:**
```env
DATABASE_URL="postgresql://postgres:password@db.your-project.supabase.co:5432/postgres?sslmode=require"
```

**`DATABASE_URL` for Vercel (production):**
Use the Transaction Pooler URL from Supabase Dashboard → Connect → Transaction pooler → URI:
```
postgresql://postgres.PROJECT_REF:PASSWORD@aws-1-REGION.pooler.supabase.com:6543/postgres?sslmode=require&pgbouncer=true
```

> Supabase free-tier DB hosts resolve to IPv6-only addresses. Vercel Lambda runs in IPv4-only networks.
> The Transaction Pooler provides an IPv4-compatible entry point. The `&pgbouncer=true` parameter
> tells Prisma to disable prepared statements (required for PgBouncer transaction mode).

---

## Project Structure

```
prowider/
├── app/
│   ├── api/
│   │   ├── leads/route.ts               # POST — validate, create lead, allocate, broadcast SSE
│   │   ├── providers/route.ts           # GET  — all providers with nested assignment data
│   │   ├── sse/route.ts                 # GET  — SSE stream with 30s keepalive pings
│   │   └── webhook/
│   │       └── quota-reset/route.ts     # POST — idempotent quota reset via WebhookEvent table
│   ├── dashboard/page.tsx               # Provider dashboard — SSE consumer, charts, provider cards
│   ├── request-service/page.tsx         # Customer lead submission form
│   ├── test-tools/page.tsx              # Internal panel: quota reset, idempotency, concurrency test
│   └── layout.tsx                       # Root layout: navigation, sidebar, footer
├── components/
│   ├── ProviderCard.tsx                 # Provider card: quota bar, assignment list, expand/collapse
│   ├── Toast.tsx                        # Toast notification system (success, error, info)
│   └── ...
├── lib/
│   ├── allocation.ts                    # Round-robin allocation with FOR UPDATE row locking
│   ├── prisma.ts                        # Singleton PrismaClient (safe across Next.js hot reloads)
│   └── sse.ts                           # SSE broadcast: module-level Set of active stream controllers
├── prisma/
│   ├── schema.prisma                    # Full DB schema — 6 models, all constraints
│   ├── migrations/                      # SQL migration history (version controlled)
│   └── seed.ts                          # Seeds 3 services, 8 providers, 3 AllocationState rows
└── README.md
```

---

## Evaluation Checklist

### Seed Data
- [x] 3 services: Service 1, Service 2, Service 3
- [x] 8 providers, each with `monthlyQuota = 10`, `leadsReceived = 0`
- [x] `AllocationState` row per service, `poolIndex = 0`

### Duplicate Prevention
- [x] Same phone + same service → 409
- [x] Same phone + different service → allowed
- [x] Enforced by `@@unique([phone, serviceId])` PostgreSQL constraint

### Mandatory Assignment
- [x] Service 1 → Provider 1 always assigned
- [x] Service 2 → Provider 5 always assigned
- [x] Service 3 → Provider 1 AND Provider 4 always assigned

### Fair Allocation
- [x] Exactly 3 providers per lead, always
- [x] Round-robin cursor persisted in `AllocationState` (survives restarts)
- [x] Cursor advances even when a provider is skipped (quota full)
- [x] Monthly quota (10) respected — over-quota providers skipped
- [x] No random selection anywhere

### Concurrency
- [x] 10 simultaneous `POST /api/leads` → exactly 30 `LeadAssignment` rows
- [x] No duplicates, no quota violations under concurrent load
- [x] `SELECT ... FOR UPDATE` on `AllocationState` + `Provider` rows
- [x] `withRetry()` handles transient pooler connection resets (2 retries)

### Real-Time Dashboard
- [x] 100% real database data — zero mock values
- [x] SSE keepalive pings every 30 seconds
- [x] New assignment visible within 1–2 seconds, no page refresh
- [x] Affected provider cards pulse on update
- [x] Toast identifies lead, service, and assigned providers by name

### Webhook
- [x] Quota resets only via `POST /api/webhook/quota-reset`
- [x] Customer form has no path to trigger a reset
- [x] Same key ×5 → processed exactly once, 4 duplicates returned
- [x] `WebhookEvent` table used as the idempotency log
- [x] Reset is atomic across all 8 providers in one transaction

### Dashboard
- [x] Provider cards at the top — first thing visible
- [x] Analytics (stats, charts, heatmap) below the cards
- [x] All 8 providers shown with quota bars and assignment history

### General
- [x] No in-memory storage, no JSON files, no SQLite, no hardcoded leads
- [x] TypeScript strict mode throughout
- [x] Live demo: https://prowider-rose.vercel.app

---

*Built for the Prowider Full Stack Developer Assignment — evaluated on allocation correctness, data consistency under concurrency, webhook idempotency, and real-time dashboard reliability.*
