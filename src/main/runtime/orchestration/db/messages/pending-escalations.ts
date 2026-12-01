import type { OrchestrationDb } from '../orchestration-db'

const UNREAD_ESCALATION = `m.type = 'escalation' AND m.read = 0 AND m.delivery_contract = 'current_delivery'`

function pendingEscalationSql(scoped: boolean): string {
  const mailbox = scoped ? 'AND m.to_handle = ?' : ''
  return `
    SELECT m.id, m.to_handle FROM messages AS m
     WHERE m.delivered_at IS NULL AND ${UNREAD_ESCALATION} ${mailbox}
    UNION ALL
    SELECT m.id, m.to_handle FROM messages AS m
     WHERE m.pointer_enter_pending > 0 AND ${UNREAD_ESCALATION} ${mailbox}
    UNION ALL
    SELECT m.id, s.mailbox_handle FROM structured_mail_sends AS s
     CROSS JOIN messages AS m ON m.id = s.message_id AND m.to_handle = s.mailbox_handle
     WHERE s.admitted = 0 AND ${UNREAD_ESCALATION} ${scoped ? 'AND s.mailbox_handle = ?' : ''}
  `
}

export function pendingEscalationMailboxes(db: OrchestrationDb): string[] {
  return db.db
    .prepare(`SELECT DISTINCT to_handle FROM (${pendingEscalationSql(false)})`)
    .all()
    .flatMap(({ to_handle }) => (typeof to_handle === 'string' ? [to_handle] : []))
}

/** Escalations owed to a local consumer. A structured reservation can still lack a journal card. */
export function hasPendingEscalation(db: OrchestrationDb, mailboxHandle: string): boolean {
  const held = db.getOutstandingMailboxDelivery(mailboxHandle)?.messageIds ?? []
  return (
    db.db
      .prepare(`
    SELECT 1 FROM (${pendingEscalationSql(true)}) AS pending
     WHERE NOT EXISTS (SELECT 1 FROM json_each(?) WHERE value = pending.id)
     LIMIT 1
  `)
      .get(mailboxHandle, mailboxHandle, mailboxHandle, JSON.stringify(held)) !== undefined
  )
}
