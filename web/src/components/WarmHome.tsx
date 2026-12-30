import { useQueryClient } from '@tanstack/react-query';

import { homeWorkspaceQuery } from '@/hooks/useHomeWorkspace';
import { useOnboardingRoute } from '@/hooks/useOnboardingRoute';
import { readSetupStatusForWarm } from '@/hooks/useServerSetup';
import { setupSkipped } from '@/hooks/useSetupGate';
import { useWarmOnInteraction } from '@/hooks/useWarmOnInteraction';
import { warmWorkspace } from '@/pages/ChatAgent/utils/warmWorkspace';

/**
 * Starts the user's computer on their first click, tap or key press in the app
 * and keeps it up while they go on (`useWarmOnInteraction`), so the Chief of
 * Staff's first chat lands on a running machine. A computer archived after a
 * week away can take a minute or more to restore, which the user would
 * otherwise wait out on their first message.
 * The start puts Home on the computer as a turn would, creating one for a user
 * who has none, which ends a self-hosted server's own setup step. So while the
 * account's setup still runs on its answers, which go through that step, it
 * waits to hear the step is not still owed. An account past setup is never sent
 * to the step (the gate routes only setup in progress), so its first chat would
 * make that computer all the same, and it warms as it would anywhere.
 */
export function WarmHome(): null {
  const queryClient = useQueryClient();
  // The live route, not the shell's: the shell renders on a remembered "done"
  // while the live one is read, and that can be stale with setup owed again.
  // Until the live read lands, a warm asks the server as setup would.
  const route = useOnboardingRoute().kind;
  const setupRunning = route === 'answers' || route === 'loading';

  useWarmOnInteraction('home', ({ current, retry }) => {
    // Home's id is read here rather than before listening, so a click made
    // while it would still be loading counts. Best effort, like the warm: a
    // send still starts the computer and shows what failed.
    const status = setupRunning ? readSetupStatusForWarm(queryClient) : Promise.resolve(null);
    void status.then((setup) => {
      if (!current()) return undefined;
      // The gate is taking this account to the step. Exit setup means go on anyway.
      if (setup?.needs_setup && !setupSkipped()) {
        retry();
        return undefined;
      }
      return queryClient.ensureQueryData(homeWorkspaceQuery(queryClient)).then(
        (home) => (current() ? warmWorkspace(home.workspace_id, queryClient, 'input') : undefined),
        // A lookup that failed started nothing.
        retry,
      );
    });
  });

  return null;
}
