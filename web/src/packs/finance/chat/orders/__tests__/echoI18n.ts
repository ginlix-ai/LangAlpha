/** A `react-i18next` whose `t` echoes the key, with `{{name}}` filled in, so
 *  an assertion can name both the sentence that was asked for and what went
 *  into it. */
export const echoI18n = () => ({
  useTranslation: () => ({
    t: (key: string, opts?: Record<string, unknown>) => {
      if (opts && typeof opts === 'object') {
        let out = key;
        for (const [k, v] of Object.entries(opts)) {
          out = out.replace(new RegExp(`{{\\s*${k}\\s*}}`, 'g'), String(v));
        }
        return out;
      }
      return key;
    },
  }),
});
