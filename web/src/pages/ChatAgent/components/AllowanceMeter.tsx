/** What a plan's computers may add up to, with the size picked counted in. */
import { useTranslation } from 'react-i18next';

import type { AllowanceFit, AllowancePart } from './computerAllowance';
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
    disk_gib: t('computers:computer.spec.disk', 'Disk'),
  };
  return (
    <div className="spec-allowance" data-over={!!block || undefined} data-testid="computer-allowance">
      {/* One line whichever it says, so the form holds still as a size goes over. */}
      <p role="status">
        {!block ? t('computers:computer.allowance.label', 'Your plan, with this one counted in')
          : block === 'size' ? t('computers:computer.allowance.size', 'Larger than your plan allows. Choose a smaller size.')
            : block === 'left' ? t('computers:computer.allowance.left', 'More than your plan has left. Choose a smaller size.')
              : t('computers:computer.allowance.full', 'Your plan is full. Remove a computer to make room.')}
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
