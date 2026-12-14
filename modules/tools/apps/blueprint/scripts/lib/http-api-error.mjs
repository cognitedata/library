/**
 * @param {unknown} value
 * @returns {string | undefined}
 */
export function formatApiErrorValue(value) {
  if (value == null) {
    return undefined;
  }

  if (typeof value === "string") {
    const trimmed = value.trim();
    return trimmed.length > 0 ? trimmed : undefined;
  }

  if (typeof value !== "object") {
    return String(value);
  }

  const record = /** @type {Record<string, unknown>} */ (value);

  const directMessage = formatApiErrorValue(record.message);
  if (directMessage) {
    return directMessage;
  }

  const nestedError = formatApiErrorValue(record.error);
  if (nestedError) {
    return nestedError;
  }

  const nestedErrors = record.errors;
  if (Array.isArray(nestedErrors) && nestedErrors.length > 0) {
    const messages = nestedErrors
      .map((item) => formatApiErrorValue(item))
      .filter((item) => typeof item === "string");
    if (messages.length > 0) {
      return messages.join("; ");
    }
  }

  try {
    return JSON.stringify(value);
  } catch {
    return String(value);
  }
}

/**
 * @param {string} body
 * @param {number} [status]
 * @returns {string}
 */
export function formatHttpErrorBody(body, status) {
  const trimmed = body.trim();
  if (!trimmed) {
    return status ? `HTTP ${status}` : "Request failed";
  }

  try {
    const json = JSON.parse(trimmed);
    return formatApiErrorValue(json) ?? trimmed;
  } catch {
    return trimmed;
  }
}

/**
 * @param {unknown} error
 * @returns {string}
 */
export function formatUnknownError(error) {
  if (error instanceof Error) {
    if ("data" in error && error.data != null) {
      const fromData = formatApiErrorValue(error.data);
      if (fromData) {
        return fromData;
      }
    }

    if ("errors" in error && Array.isArray(error.errors) && error.errors.length > 0) {
      const messages = error.errors
        .map((item) => formatApiErrorValue(item))
        .filter((item) => typeof item === "string");
      if (messages.length > 0) {
        return messages.join("; ");
      }
    }

    return error.message;
  }

  return formatApiErrorValue(error) ?? String(error);
}
