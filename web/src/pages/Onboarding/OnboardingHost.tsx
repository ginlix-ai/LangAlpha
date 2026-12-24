import { useEffect, useMemo } from 'react';
import { useOnboarding } from './OnboardingProvider';
import { PageIntroModal } from './engine/PageIntroModal';
import { WhatsNewModal } from './engine/WhatsNewModal';
import { playableIntro } from './engine/introScenes';

/**
 * Renders the active onboarding popup: the contextual page intro or the
 * versioned What's-New modal, one at a time. Mounted once inside the
 * authenticated shell. The getting-started list lives in the sidebar.
 */
export function OnboardingHost() {
  const { phase, activeIntro, unseen, dismissPageIntro, abandonPageIntro, acknowledgeWhatsNew } =
    useOnboarding();
  const intro = useMemo(() => activeIntro && playableIntro(activeIntro), [activeIntro]);
  // Nothing of it can show, so it is closed unseen, as one whose copy failed is.
  const unplayable = phase === 'pageIntro' && activeIntro !== null && intro === null;
  useEffect(() => {
    if (unplayable) abandonPageIntro();
  }, [unplayable, abandonPageIntro]);

  return (
    <>
      {phase === 'pageIntro' && intro && (
        // Keyed so step state never leaks between two different intros.
        <PageIntroModal
          key={intro.id}
          intro={intro}
          onClose={dismissPageIntro}
          onAbandon={abandonPageIntro}
        />
      )}
      {phase === 'whatsNew' && (
        <WhatsNewModal announcements={unseen} onAcknowledge={acknowledgeWhatsNew} />
      )}
    </>
  );
}
