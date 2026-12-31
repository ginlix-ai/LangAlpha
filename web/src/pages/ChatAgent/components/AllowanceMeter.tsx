/** What a plan runs at once and keeps, with the size picked counted in. */
import { Trans, useTranslation } from 'react-i18next';

import { shortName, type AllowanceFit, type AllowancePart } from './computerAllowance';
import './specPicker.css';

export function AllowanceMeter({ fit }: { fit: AllowanceFit }) {
  const { t } = useTranslation();
  const { uses, block } = fit;
  // An unlimited plan has nothing to measure against.
  const limited = uses.filter((u) => u.limit !== -1);
  if (!limited.length) return null;
  const label: Record<AllowancePart, string> = {
    cpu: t('computers:computer.spec.cpu', 'CPU'),
    memory_gib: t('computers:computer.spec.memory', 'Memory'),
    disk_gib: t('computers:computer.allowance.disk', 'All disks'),
  };
  const stop = block?.why === 'running' ? block.stop : null;
  return (
    <div className="spec-allowance" data-over={!!block || undefined} data-testid="computer-allowance">
      {/* One line whichever it says, so the form holds still as a size goes over. */}
      <p role="status">
        {!block ? (
          t('computers:computer.allowance.label', 'Your plan, with this one counted in')
        ) : block.why === 'size' ? (
          t('computers:computer.allowance.size', 'Larger than your plan runs. Choose a smaller size.')
        ) : block.why === 'disk' ? (
          t('computers:computer.allowance.diskOver', 'More disk than your plan keeps. Choose less.')
        ) : stop ? (
          <Trans
            t={t}
            i18nKey="computers:computer.allowance.stopOne"
            defaults="Over your plan while <b>{{name}}</b> is running."
            values={{ name: shortName(stop.name) }}
            components={{ b: <b /> }}
          />
        ) : (
          t('computers:computer.allowance.stopSome', 'Too much is running. Stop some computers first.')
        )}
      </p>
      <div className="spec-allowance-parts">
        {limited.map(({ part, used, adds, limit, over }) => {
          const all = Math.max(limit, used + adds);
          return (
            <div key={part} data-over={over || undefined}>
              <span>{label[part]}</span>
              <b>
                {part === 'cpu'
                  ? t('computers:computer.allowance.of', '{{n}}/{{limit}}', { n: used + adds, limit })
                  : t('computers:computer.allowance.ofGb', '{{n}}/{{limit}} GB', { n: used + adds, limit })}
              </b>
              <i aria-hidden="true">
                <i style={{ width: `${(used / all) * 100}%` }} />
                <i data-adds style={{ width: `${(adds / all) * 100}%` }} />
              </i>
            </div>
          );
        })}
      </div>
    </div>
  );
}
