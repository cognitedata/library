import { MsgReader, type FieldsData } from '@kenjiuno/msgreader-web-ng';

export interface ParsedOutlookMessage {
  subject: string;
  from: string;
  to: string;
  cc: string;
  sentAt: string;
  bodyHtml: string | null;
  bodyText: string;
  attachmentNames: string[];
}

function formatPerson(name?: string, email?: string): string {
  if (name && email && name !== email) return `${name} <${email}>`;
  return name ?? email ?? '';
}

function formatSender(data: FieldsData): string {
  return (
    formatPerson(data.senderName, data.senderSmtpAddress ?? data.senderEmail) ||
    '—'
  );
}

function formatRecipients(
  recipients: FieldsData[] | undefined,
  type: 'to' | 'cc' | 'bcc',
): string {
  const filtered =
    recipients?.filter((recipient) => recipient.recipType === type) ?? [];
  if (filtered.length === 0) return '—';

  return filtered
    .map((recipient) =>
      formatPerson(recipient.name, recipient.smtpAddress ?? recipient.email),
    )
    .filter(Boolean)
    .join(', ');
}

function decodeHtmlBody(data: FieldsData): string | null {
  if (data.bodyHtml) return data.bodyHtml;
  if (data.html) return new TextDecoder().decode(data.html);
  return null;
}

export function parseOutlookMsg(buffer: ArrayBuffer): ParsedOutlookMessage {
  const reader = new MsgReader(buffer);
  const data = reader.getFileData();

  if (data.error) {
    throw new Error(data.error);
  }

  const attachmentNames =
    data.attachments
      ?.map((attachment) => attachment.fileName ?? attachment.name)
      .filter((name): name is string => Boolean(name)) ?? [];

  return {
    subject: data.subject ?? '(No subject)',
    from: formatSender(data),
    to: formatRecipients(data.recipients, 'to'),
    cc: formatRecipients(data.recipients, 'cc'),
    sentAt:
      data.messageDeliveryTime ??
      data.clientSubmitTime ??
      data.creationTime ??
      '—',
    bodyHtml: decodeHtmlBody(data),
    bodyText: data.body ?? data.preview ?? '',
    attachmentNames,
  };
}
