import { describe, expect, it } from 'vitest';
import { render } from '@testing-library/react';
import { TermLink } from '../TermPanel';

describe('TermLink', () => {
  it('opens only a web address, and shows any other scheme as text', () => {
    const { container, rerender } = render(<TermLink href="https://www.sec.gov/x">EDGAR</TermLink>);
    expect(container.querySelector('a')?.getAttribute('href')).toBe('https://www.sec.gov/x');

    rerender(<TermLink href="data:text/html,<script>1</script>">EDGAR</TermLink>);
    expect(container.querySelector('a')).toBeNull();
    expect(container.textContent).toContain('EDGAR');
  });
});
