import type { OrchestrationDb } from '../orchestration-db'

/** Escalations owed to a local consumer. A structured reservation can still lack a journal card. */
export function hasPendingEscalation(db: OrchestrationDb, mailboxHandle: string): boolean {
  const held = db.getOutstandingMailboxDelivery(mailboxHandle)?.messageIds ?? []
  return (
    db.db
      .prepare(`
    SELECT 1 FROM messages AS m
     WHERE m.to_handle = ? AND m.type = 'escalation' AND m.read = 0
       AND m.delivery_contract = 'current_delivery'
       AND (m.delivered_at IS NULL OR m.pointer_enter_pending > 0 OR EXISTS (
         SELECT 1 FROM structured_mail_sends AS s
          WHERE s.mailbox_handle = m.to_handle AND s.message_id = m.id AND s.admitted = 0
       ))
       AND NOT EXISTS (SELECT 1 FROM json_each(?) WHERE value = m.id)
     LIMIT 1
  `)
      .get(mailboxHandle, JSON.stringify(held)) !== undefined
  )
}
