import { FileText } from 'lucide-react';
import type { CliApproval } from '@/api/cliApprovals';
import { SecretImportList } from '@/pages/Plugins/components/secrets/SecretImportList';

/**
 * What a `.env` import asks to write: the file on the computer, then the
 * names, those that would replace a saved value first. The values stay on the
 * computer until the server reads them on approval.
 */
export default function SecretImportBody({ approval }: { approval: Extract<CliApproval, { action: 'secret_import' }> }) {
  const source = approval.details.source.trim();
  return (
    <>
      {source && (
        <p
          data-testid="cli-approval-import-source"
          className="flex items-start gap-2 font-mono text-xs break-all"
          style={{ color: 'var(--color-text-secondary)' }}
        >
          <FileText className="mt-px h-3.5 w-3.5 shrink-0" aria-hidden />
          <span className="min-w-0">{source}</span>
        </p>
      )}
      <SecretImportList secrets={approval.target.secrets} skipped={approval.details.skipped} />
    </>
  );
}
