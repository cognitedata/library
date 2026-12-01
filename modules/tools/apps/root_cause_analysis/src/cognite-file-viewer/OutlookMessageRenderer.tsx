import DOMPurify from 'dompurify';
import { type ReactNode, useEffect, useState } from 'react';

import { parseOutlookMsg, type ParsedOutlookMessage } from './parseOutlookMsg';

const EMAIL_BODY_SANITIZE_OPTIONS = {
  ALLOWED_TAGS: [
    'p',
    'br',
    'b',
    'i',
    'u',
    'strong',
    'em',
    'a',
    'ul',
    'ol',
    'li',
    'div',
    'span',
    'table',
    'tr',
    'td',
    'th',
    'thead',
    'tbody',
    'h1',
    'h2',
    'h3',
    'pre',
    'blockquote',
  ],
  ALLOWED_ATTR: ['href', 'target', 'rel', 'class', 'style', 'colspan', 'rowspan'],
};

function DefaultLoading() {
  return <div style={{ padding: 16, color: '#666' }}>Loading email...</div>;
}

function DefaultError({ error }: { error: Error }) {
  return (
    <div style={{ padding: 16, color: '#c00' }}>
      Failed to load email: {error.message}
    </div>
  );
}

function MetadataRow({ label, value }: { label: string; value: string }) {
  return (
    <div style={{ display: 'grid', gridTemplateColumns: '72px 1fr', gap: 8 }}>
      <div style={{ color: '#666', fontWeight: 600 }}>{label}</div>
      <div style={{ whiteSpace: 'pre-wrap', wordBreak: 'break-word' }}>{value}</div>
    </div>
  );
}

function MessageBody({ message }: { message: ParsedOutlookMessage }) {
  if (message.bodyHtml) {
    return (
      <div
        style={{ lineHeight: 1.5, fontSize: 14 }}
        dangerouslySetInnerHTML={{
          __html: DOMPurify.sanitize(message.bodyHtml, EMAIL_BODY_SANITIZE_OPTIONS),
        }}
      />
    );
  }

  if (message.bodyText) {
    return (
      <pre
        style={{
          margin: 0,
          whiteSpace: 'pre-wrap',
          wordBreak: 'break-word',
          fontFamily: 'inherit',
          fontSize: 14,
          lineHeight: 1.5,
        }}
      >
        {message.bodyText}
      </pre>
    );
  }

  return <div style={{ color: '#666' }}>No message body.</div>;
}

export function OutlookMessageRenderer({
  url,
  renderLoading,
  renderError,
}: {
  url: string;
  renderLoading?: () => ReactNode;
  renderError?: (error: Error) => ReactNode;
}) {
  const [message, setMessage] = useState<ParsedOutlookMessage | null>(null);
  const [error, setError] = useState<Error | null>(null);

  useEffect(() => {
    let cancelled = false;

    fetch(url)
      .then((response) => {
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
        return response.arrayBuffer();
      })
      .then((buffer) => {
        if (cancelled) return;
        setMessage(parseOutlookMsg(buffer));
        setError(null);
      })
      .catch((err) => {
        if (!cancelled) {
          setMessage(null);
          setError(err instanceof Error ? err : new Error(String(err)));
        }
      });

    return () => {
      cancelled = true;
    };
  }, [url]);

  if (error) {
    return renderError ? renderError(error) : <DefaultError error={error} />;
  }
  if (!message) {
    return renderLoading ? renderLoading() : <DefaultLoading />;
  }

  return (
    <div
      style={{
        display: 'flex',
        flexDirection: 'column',
        gap: 16,
        padding: 16,
        height: '100%',
        overflow: 'auto',
        boxSizing: 'border-box',
      }}
    >
      <div style={{ display: 'flex', flexDirection: 'column', gap: 8, fontSize: 13 }}>
        <MetadataRow label="Subject" value={message.subject} />
        <MetadataRow label="From" value={message.from} />
        <MetadataRow label="To" value={message.to} />
        {message.cc !== '—' && <MetadataRow label="Cc" value={message.cc} />}
        <MetadataRow label="Sent" value={message.sentAt} />
        {message.attachmentNames.length > 0 && (
          <MetadataRow
            label="Files"
            value={message.attachmentNames.join(', ')}
          />
        )}
      </div>
      <div
        style={{
          borderTop: '1px solid #e5e7eb',
          paddingTop: 16,
        }}
      >
        <MessageBody message={message} />
      </div>
    </div>
  );
}
