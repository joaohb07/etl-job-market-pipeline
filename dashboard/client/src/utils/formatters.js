/**
 * Formats a numeric EUR compensation figure using Eurozone locale conventions without decimals.
 *
 * @param {number | null | undefined} val - Numeric EUR salary amount.
 * @returns {string} Formatted currency string (e.g., ``€85,000``) or ``N/A`` when nullish.
 */
export function formatEur(val) {
  if (val === null || val === undefined) return 'N/A';
  return new Intl.NumberFormat('en-IE', {
    style: 'currency',
    currency: 'EUR',
    maximumFractionDigits: 0,
  }).format(val);
}

/**
 * Formats an ISO timestamp into a readable local date & time string.
 *
 * @param {string | null | undefined} iso
 * @returns {string}
 */
export function formatDateTime(iso) {
  if (!iso) return '—';
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  return date.toLocaleString(undefined, {
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  });
}