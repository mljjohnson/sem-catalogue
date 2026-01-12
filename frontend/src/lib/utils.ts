// Get current environment/domain information
export function getCurrentEnvironment(): {
  hostname: string;
  origin: string;
  isLocalhost: boolean;
  isStaging: boolean;
  isProduction: boolean;
  environment: 'local' | 'staging' | 'production' | 'unknown';
} {
  if (typeof window === 'undefined') {
    return {
      hostname: 'unknown',
      origin: 'unknown',
      isLocalhost: false,
      isStaging: false,
      isProduction: false,
      environment: 'unknown'
    };
  }

  const hostname = window.location.hostname.toLowerCase();
  const origin = window.location.origin;
  
  const isLocalhost = hostname === 'localhost' || hostname === '127.0.0.1' || hostname.startsWith('192.168.');
  // Specifically check for staging.marketplaceinnovate.co or any staging subdomain
  const isStaging = 
    hostname === 'staging.marketplaceinnovate.co' ||
    hostname.includes('staging.marketplaceinnovate.co') ||
    (hostname.includes('staging') && hostname.includes('marketplaceinnovate.co')) ||
    hostname.includes('stage') ||
    hostname.includes('dev');
  
  // Production is marketplaceinnovate.co (without staging)
  const isProduction = 
    !isLocalhost && 
    !isStaging && 
    (hostname === 'marketplaceinnovate.co' || 
     hostname.includes('marketplaceinnovate.co'));

  let environment: 'local' | 'staging' | 'production' | 'unknown' = 'unknown';
  if (isLocalhost) {
    environment = 'local';
  } else if (isStaging) {
    environment = 'staging';
  } else if (isProduction) {
    environment = 'production';
  }

  return {
    hostname,
    origin,
    isLocalhost,
    isStaging,
    isProduction,
    environment
  };
}

