import './styles.css';
import type { ReactNode } from 'react';

export const metadata = { title: 'Webhook operations', description: 'Reliable webhook processor operations console' };

export default function RootLayout({ children }: { children: ReactNode }) {
  return <html lang="en"><body>{children}</body></html>;
}
