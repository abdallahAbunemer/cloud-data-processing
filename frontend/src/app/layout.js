import './globals.css';

export const metadata = {
  title: 'Parallel Data Processing Service',
  description:
    'Import, profile, and process CSV, JSON or Parquet datasets with Apache Spark on AWS EMR.',
};

export default function RootLayout({ children }) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
