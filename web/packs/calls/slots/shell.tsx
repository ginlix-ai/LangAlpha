import { Phone } from 'lucide-react';
import { withCopy } from '@/i18n';
import type { ShellPart } from '@/packs/slots/shell';
import { callsKeys } from '../keys';

// The call tools: Meeting Agent, Call Calendar, Call Summarizer and
// Briefings & Alerts, one page with its own tool menu, so the rail carries
// one entry rather than four.

const shell: ShellPart = {
  routes: [
    {
      section: 'calls',
      paths: ['/calls', '/calls/:tool'],
      load: withCopy(() => import('../CallsPage'), ['calls', 'filePanel']),
    },
  ],
  nav: [{ key: '/calls', icon: Phone, labelKey: 'sidebar.calls', match: 'exact-or-sub', place: { after: '/automations' } }],
  feedEvents: {
    // A call was booked, cancelled or summarized, here or in another tab.
    'calls.meetings_changed': (_event, { queryClient }) =>
      Promise.all([
        queryClient.invalidateQueries({ queryKey: callsKeys.meetings() }),
        queryClient.invalidateQueries({ queryKey: callsKeys.calendars() }),
      ]),
    'calls.preferences_changed': (_event, { queryClient }) =>
      Promise.all([
        queryClient.invalidateQueries({ queryKey: callsKeys.preferences() }),
        queryClient.invalidateQueries({ queryKey: callsKeys.calendars() }),
      ]),
  },
};

export default shell;
