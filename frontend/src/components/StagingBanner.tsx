'use client';

import { useState, useEffect } from 'react';
import { usePathname } from 'next/navigation';
import { getCurrentEnvironment } from '../lib/utils';
import { LinkOutlined, CloseOutlined } from '@ant-design/icons';

export default function StagingBanner() {
  const pathname = usePathname();
  const [isVisible, setIsVisible] = useState(false);
  const [env, setEnv] = useState<ReturnType<typeof getCurrentEnvironment> | null>(null);

  useEffect(() => {
    const environment = getCurrentEnvironment();
    // Debug log to verify environment detection in staging/production
    // eslint-disable-next-line no-console
    console.log('[StagingBanner] Environment detected:', environment);
    setEnv(environment);

    // Show banner if on staging domain or localhost
    if (environment.isStaging || environment.isLocalhost || environment.hostname.includes('staging.marketplaceinnovate.co')) {
      setIsVisible(true);
    }
  }, []);

  // Hide banner on the content surface — it has its own header. Match the
  // content route exactly / as a path prefix so we don't also hide it on the
  // unrelated content-vision / content-websearch experiment routes.
  if (pathname === '/content' || pathname?.startsWith('/content/')) return null;

  if (!isVisible || !env) return null;

  const isLocalhost = env.isLocalhost;
  const isStaging = env.isStaging;

  return (
    <div style={{
      backgroundColor: '#facc15',
      borderBottom: '2px solid #eab308',
      padding: '12px 16px',
      boxShadow: '0 2px 4px rgba(0,0,0,0.1)'
    }}>
      <div style={{ maxWidth: '1280px', margin: '0 auto' }}>
        <div style={{
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'center',
          flexWrap: 'wrap',
          gap: '12px'
        }}>
          <span style={{
            display: 'inline-flex',
            alignItems: 'center',
            padding: '4px 12px',
            borderRadius: '9999px',
            fontSize: '12px',
            fontWeight: 'bold',
            backgroundColor: '#ca8a04',
            color: '#ffffff',
            textTransform: 'uppercase',
            letterSpacing: '0.05em'
          }}>
            {isLocalhost ? 'Localhost' : 'Staging'}
          </span>
          <span style={{
            fontSize: '14px',
            fontWeight: '500',
            color: '#854d0e'
          }}>
            {isLocalhost 
              ? 'You are viewing the local development environment. For the production version, please use:'
              : 'You are viewing the staging environment. For the production version, please use:'
            }
          </span>
          <a
            href="https://marketplaceinnovate.co/catalogue"
            target="_blank"
            rel="noopener noreferrer"
            style={{
              fontSize: '14px',
              fontWeight: 'bold',
              color: '#422006',
              textDecoration: 'underline',
              textUnderlineOffset: '2px',
              display: 'inline-flex',
              alignItems: 'center',
              gap: '4px',
              transition: 'color 0.2s'
            }}
            onMouseEnter={(e) => e.currentTarget.style.color = '#854d0e'}
            onMouseLeave={(e) => e.currentTarget.style.color = '#422006'}
          >
            https://marketplaceinnovate.co/catalogue
            <LinkOutlined style={{ fontSize: '16px' }} />
          </a>
          <button
            onClick={() => setIsVisible(false)}
            style={{
              color: '#854d0e',
              background: 'transparent',
              border: 'none',
              cursor: 'pointer',
              padding: '4px',
              borderRadius: '4px',
              display: 'inline-flex',
              alignItems: 'center',
              transition: 'background-color 0.2s, color 0.2s'
            }}
            onMouseEnter={(e) => {
              e.currentTarget.style.backgroundColor = '#facc15';
              e.currentTarget.style.color = '#422006';
            }}
            onMouseLeave={(e) => {
              e.currentTarget.style.backgroundColor = 'transparent';
              e.currentTarget.style.color = '#854d0e';
            }}
            aria-label="Dismiss banner"
          >
            <CloseOutlined style={{ fontSize: '20px' }} />
          </button>
        </div>
      </div>
    </div>
  );
}

