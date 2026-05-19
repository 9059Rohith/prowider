import { NextRequest, NextResponse } from 'next/server'
import { prisma } from '@/lib/prisma'
import { allocateProviders } from '@/lib/allocation'
import { broadcastLeadAssigned } from '@/lib/sse'
import { Prisma } from '@prisma/client'

/** Retry a function up to `retries` times on transient Prisma connection errors */
async function withRetry<T>(fn: () => Promise<T>, retries = 2): Promise<T> {
  for (let attempt = 0; attempt <= retries; attempt++) {
    try {
      return await fn()
    } catch (e: unknown) {
      // Don't retry business logic errors
      if (e && typeof e === 'object' && 'code' in e) {
        const code = (e as { code: string }).code
        if (code === 'DUPLICATE_LEAD') throw e
        // Retry on Prisma connection/timeout errors
        const connectionCodes = ['P1001', 'P1002', 'P1008', 'P1017', 'P1009']
        if (!connectionCodes.includes(code) && attempt < retries) {
          // Unknown Prisma/DB error — check message for connection reset
          const msg = 'message' in e ? String((e as { message: string }).message) : ''
          if (!msg.includes('connection') && !msg.includes('Connection') && !msg.includes('closed')) {
            throw e
          }
        }
      } else if (attempt < retries) {
        throw e
      }
      if (attempt === retries) throw e
      // Brief wait before retry
      await new Promise((r) => setTimeout(r, 300 * (attempt + 1)))
      try { await prisma.$connect() } catch { /* ignore reconnect errors */ }
    }
  }
  throw new Error('Unreachable')
}

export async function POST(request: NextRequest) {
  let body: unknown
  try {
    body = await request.json()
  } catch {
    return NextResponse.json({ success: false, error: 'Invalid JSON body' }, { status: 400 })
  }

  const { name, phone, city, serviceId, description } = body as {
    name?: string
    phone?: string
    city?: string
    serviceId?: number
    description?: string
  }

  // ── Input validation ─────────────────────────────────────────────────────
  if (!name || !phone || !city || !serviceId || !description) {
    return NextResponse.json(
      { success: false, error: 'All fields are required.' },
      { status: 400 }
    )
  }

  if (!/^\d{10}$/.test(phone)) {
    return NextResponse.json(
      { success: false, error: 'Phone must be exactly 10 digits.' },
      { status: 400 }
    )
  }

  if (![1, 2, 3].includes(serviceId)) {
    return NextResponse.json(
      { success: false, error: 'Invalid serviceId. Must be 1, 2, or 3.' },
      { status: 400 }
    )
  }

  if (description.trim().length < 20) {
    return NextResponse.json(
      { success: false, error: 'Description must be at least 20 characters.' },
      { status: 400 }
    )
  }

  try {
    // ── Transaction with row-level locking (with retry for connection resets) ──
    const result = await withRetry(() => prisma.$transaction(
      async (tx) => {
        // 1. Create the lead
        let lead
        try {
          lead = await tx.lead.create({
            data: { name, phone, city, description, serviceId },
          })
        } catch (e) {
          if (
            e instanceof Prisma.PrismaClientKnownRequestError &&
            e.code === 'P2002'
          ) {
            throw { code: 'DUPLICATE_LEAD' }
          }
          throw e
        }

        // 2. Allocate providers (includes row-level locking inside)
        const providerIds = await allocateProviders(tx, serviceId)

        if (providerIds.length < 3) {
          throw { code: 'NO_PROVIDERS', message: 'Not enough providers are available at this time. Please reset quotas and try again.' }
        }

        // 3. Create LeadAssignment rows
        await tx.leadAssignment.createMany({
          data: providerIds.map((providerId) => ({ leadId: lead.id, providerId })),
          skipDuplicates: true,
        })

        // 4. Increment leadsReceived for each assigned provider
        await tx.provider.updateMany({
          where: { id: { in: providerIds } },
          data: { leadsReceived: { increment: 1 } },
        })

        // 5. Fetch updated provider details for response
        const assignedProviders = await tx.provider.findMany({
          where: { id: { in: providerIds } },
          select: { id: true, name: true, leadsReceived: true, monthlyQuota: true },
        })

        const service = await tx.service.findUnique({
          where: { id: serviceId },
          select: { name: true },
        })

        return { lead, assignedProviders, serviceName: service?.name ?? `Service ${serviceId}` }
      },
      { timeout: 30000 }
    ))

    // ── Broadcast SSE event ──────────────────────────────────────────────────
    broadcastLeadAssigned({
      type: 'lead_assigned',
      leadId: result.lead.id,
      service: result.serviceName,
      assignedProviders: result.assignedProviders,
      timestamp: new Date().toISOString(),
    })

    return NextResponse.json({
      success: true,
      leadId: result.lead.id,
      assignedProviders: result.assignedProviders.map((p) => p.name),
    })
  } catch (e: unknown) {
    if (e && typeof e === 'object' && 'code' in e) {
      const code = (e as { code: string; message?: string }).code
      if (code === 'DUPLICATE_LEAD') {
        return NextResponse.json(
          { success: false, error: 'You have already submitted a request for this service.' },
          { status: 409 }
        )
      }
      if (code === 'NO_PROVIDERS') {
        const msg = e && typeof e === 'object' && 'message' in e ? String((e as { message: unknown }).message) : 'No providers available.'
        return NextResponse.json(
          { success: false, error: msg },
          { status: 503 }
        )
      }
    }
    console.error('[POST /api/leads]', e)
    return NextResponse.json(
      { success: false, error: 'Internal server error. Please try again.' },
      { status: 500 }
    )
  }
}
