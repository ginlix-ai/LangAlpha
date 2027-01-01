import { Fragment } from 'react';

/** A machine name (`WIND_API_KEY`, `update_page_properties`), which breaks
 *  after an underscore before it breaks a word. */
export function SnakeName({ name }: { name: string }) {
  return name.split(/(?<=_)/).map((part, i) => (
    <Fragment key={i}>
      {i > 0 && <wbr />}
      {part}
    </Fragment>
  ));
}
