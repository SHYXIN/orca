import type { StructuredMailSendRow } from '../../db/messages/structured-mail-send-store'
import type { StructuredMailboxPointerHost } from '../structured-pointer/structured-mailbox-pointer-host-contract'
import type { JournalMailObservation } from '../../../../native-chat/agent-session-journal/journal-mail-observation'

export async function observeStructuredMailAttempt(
  host: Pick<StructuredMailboxPointerHost, 'observe' | 'observeMail'>,
  row: StructuredMailSendRow
): Promise<JournalMailObservation> {
  return host.observeMail
    ? host.observeMail(row)
    : {
        epoch: '',
        state: await host.observe(row.session_id, row.operation_id),
        body: null,
        withdrawal: 'unknown'
      }
}
