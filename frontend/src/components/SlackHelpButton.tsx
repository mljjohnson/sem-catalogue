'use client'

import { useState, useEffect, useRef } from 'react'
import { usePathname } from 'next/navigation'

export default function SlackHelpButton() {
  const [isOpen, setIsOpen] = useState(false)
  const containerRef = useRef<HTMLDivElement>(null)

  // The /content subtree uses a blue-anchored design system; everywhere else
  // keeps the original orange gradient. usePathname() returns the path without
  // the /catalogue basePath, so the route reads as /content here.
  const pathname = usePathname()
  const isBlue = pathname?.startsWith('/content') ?? false

  const buttonGradient = isBlue
    ? 'linear-gradient(90deg, #60a5fa 0%, #2563eb 50%, #1e3a8a 100%)'
    : 'linear-gradient(90deg, #F7971E 0%, #FF512F 50%, #DD2476 100%)'
  const mentionGradient = isBlue
    ? 'linear-gradient(90deg, #2563eb 0%, #1e3a8a 100%)'
    : 'linear-gradient(90deg, #F7971E 0%, #FF512F 100%)'
  const buttonShadow = isBlue
    ? '0 4px 12px rgba(37, 99, 235, 0.35)'
    : '0 4px 12px rgba(221, 36, 118, 0.35)'
  const buttonShadowHover = isBlue
    ? '0 6px 16px rgba(37, 99, 235, 0.45)'
    : '0 6px 16px rgba(221, 36, 118, 0.45)'
  const popupShadow = isBlue
    ? '0 10px 40px rgba(37, 99, 235, 0.12)'
    : '0 10px 40px rgba(247, 151, 30, 0.12)'

  // Close popup when clicking outside
  useEffect(() => {
    const handleClickOutside = (event: MouseEvent) => {
      if (containerRef.current && !containerRef.current.contains(event.target as Node)) {
        setIsOpen(false)
      }
    }

    if (isOpen) {
      document.addEventListener('mousedown', handleClickOutside)
    }

    return () => {
      document.removeEventListener('mousedown', handleClickOutside)
    }
  }, [isOpen])

  return (
    <div ref={containerRef} style={{ position: 'fixed', bottom: '24px', right: '24px', zIndex: 1000 }}>
      {/* Popup Content - appears above the button when open */}
      {isOpen && (
        <div
          style={{
            position: 'absolute',
            bottom: '52px',
            right: '0',
            width: '320px',
            backgroundColor: 'white',
            borderRadius: '12px',
            boxShadow: popupShadow,
            padding: '20px',
            border: '1px solid #eef0f4',
            opacity: 1,
            transform: 'translateY(0)',
            transition: 'opacity 0.2s ease-in, transform 0.2s ease-in',
          }}
          onClick={(e) => e.stopPropagation()}
        >
          <div style={{ marginBottom: '16px' }}>
            <p style={{ fontSize: '14px', color: '#374151', lineHeight: '1.6', margin: 0 }}>
              If you have any questions, feature requests, or bugs, please DM the Innovation Team on Slack:
            </p>
          </div>
          
          <div style={{ display: 'flex', flexDirection: 'column', gap: '8px' }}>
            <a
              href="https://marketplace.enterprise.slack.com/team/U042U5K95EZ"
              target="_blank"
              rel="noopener noreferrer"
              style={{
                textDecoration: 'none',
                fontSize: '14px',
                fontWeight: '500',
                padding: '8px 12px',
                borderRadius: '6px',
                backgroundColor: '#F3F4F6',
                transition: 'background-color 0.2s',
                display: 'block',
              }}
              onMouseEnter={(e) => {
                e.currentTarget.style.backgroundColor = '#E5E7EB'
              }}
              onMouseLeave={(e) => {
                e.currentTarget.style.backgroundColor = '#F3F4F6'
              }}
            >
              <span style={{
                background: mentionGradient,
                WebkitBackgroundClip: 'text',
                WebkitTextFillColor: 'transparent',
                backgroundClip: 'text',
              }}>@Marcus</span>
            </a>
            
            <a
              href="https://marketplace.enterprise.slack.com/team/U0837JWAQ9H"
              target="_blank"
              rel="noopener noreferrer"
              style={{
                textDecoration: 'none',
                fontSize: '14px',
                fontWeight: '500',
                padding: '8px 12px',
                borderRadius: '6px',
                backgroundColor: '#F3F4F6',
                transition: 'background-color 0.2s',
                display: 'block',
              }}
              onMouseEnter={(e) => {
                e.currentTarget.style.backgroundColor = '#E5E7EB'
              }}
              onMouseLeave={(e) => {
                e.currentTarget.style.backgroundColor = '#F3F4F6'
              }}
            >
              <span style={{
                background: mentionGradient,
                WebkitBackgroundClip: 'text',
                WebkitTextFillColor: 'transparent',
                backgroundClip: 'text',
              }}>@Caitlin Hathaway</span>
            </a>
            
            <a
              href="https://marketplace.enterprise.slack.com/team/U07V36BJXS7"
              target="_blank"
              rel="noopener noreferrer"
              style={{
                textDecoration: 'none',
                fontSize: '14px',
                fontWeight: '500',
                padding: '8px 12px',
                borderRadius: '6px',
                backgroundColor: '#F3F4F6',
                transition: 'background-color 0.2s',
                display: 'block',
              }}
              onMouseEnter={(e) => {
                e.currentTarget.style.backgroundColor = '#E5E7EB'
              }}
              onMouseLeave={(e) => {
                e.currentTarget.style.backgroundColor = '#F3F4F6'
              }}
            >
              <span style={{
                background: mentionGradient,
                WebkitBackgroundClip: 'text',
                WebkitTextFillColor: 'transparent',
                backgroundClip: 'text',
              }}>@Sidd</span>
            </a>
          </div>
        </div>
      )}

      {/* Help Icon Button - sem-catalogue gradient theme */}
      <button
        onClick={() => setIsOpen(!isOpen)}
        style={{
          width: '44px',
          height: '44px',
          borderRadius: '50%',
          background: buttonGradient,
          border: 'none',
          cursor: 'pointer',
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'center',
          boxShadow: buttonShadow,
          transition: 'box-shadow 0.2s ease, transform 0.2s ease',
          transform: 'scale(1)',
        }}
        onMouseEnter={(e) => {
          e.currentTarget.style.transform = 'scale(1.05)'
          e.currentTarget.style.boxShadow = buttonShadowHover
        }}
        onMouseLeave={(e) => {
          e.currentTarget.style.transform = 'scale(1)'
          e.currentTarget.style.boxShadow = buttonShadow
        }}
        aria-label="Report a bug or contact support"
      >
        <svg
          width="20"
          height="20"
          viewBox="0 0 24 24"
          fill="none"
          xmlns="http://www.w3.org/2000/svg"
          style={{ display: 'block', margin: '0 auto', flexShrink: 0 }}
        >
          <path
            d="M12 2C6.48 2 2 6.48 2 12s4.48 10 10 10 10-4.48 10-10S17.52 2 12 2zm1 17h-2v-2h2v2zm2.07-7.75l-.9.92C13.45 12.9 13 13.5 13 15h-2v-.5c0-1.1.45-2.1 1.17-2.83l1.24-1.26c.37-.36.59-.86.59-1.41 0-1.1-.9-2-2-2s-2 .9-2 2H8c0-2.21 1.79-4 4-4s4 1.79 4 4c0 .88-.36 1.68-.93 2.25z"
            fill="white"
          />
        </svg>
      </button>
    </div>
  )
}
