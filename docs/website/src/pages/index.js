import React from 'react';
import Layout from '@theme/Layout';
import Link from '@docusaurus/Link';
import useBaseUrl from '@docusaurus/useBaseUrl';

export default function Home() {
  return (
    <Layout title="{kehrnel}" description="Multi-tenant healthcare runtime: API, CLI and MCP">
      <main className="kehrnel-home">
        <section className="kehrnel-hero">
          <img src={useBaseUrl('/img/logo.svg')} alt="{kehrnel} Logo" className="kehrnel-hero-logo" />
          <p className="kehrnel-hero-claim">
            Multi-tenant, multi-strategy healthcare data runtime.
          </p>
          <p className="kehrnel-hero-subtitle">
            Run openEHR RPS Dual, openEHR Analytics, SNOMED CT and FHIR Resource Store through one API, CLI and MCP server. Select an environment, activation slot and verified data store for every operation.
          </p>
          <div className="kehrnel-hero-actions">
            <Link className="button button--primary button--lg" to={useBaseUrl('/docs/getting-started/quickstart')}>
              Get started
            </Link>
            <Link className="button button--primary button--lg" to={useBaseUrl('/docs')}>
              Documentation
            </Link>
            <Link className="button button--secondary button--lg" to={useBaseUrl('/docs/api/endpoint-catalog')}>
              API Catalog
            </Link>
            <a className="button button--secondary button--lg" href="/docs" target="_blank" rel="noopener noreferrer">
              Swagger UI
            </a>
            <Link className="button button--secondary button--lg" to={useBaseUrl('/docs/mcp/overview')}>MCP tools</Link>
          </div>
        </section>

        <section className="kehrnel-grid">
          <article className="kehrnel-card">
            <h2>Strategy Packs</h2>
            <p>Persistence behavior is defined by pack contracts (`manifest.json`, `spec.json`, schema/defaults).</p>
            <Link to={useBaseUrl('/docs/strategies/overview')}>Explore strategies</Link>
          </article>
          <article className="kehrnel-card">
            <h2>Independent request context</h2>
            <p>Concurrent users select their own environment, strategy slot and data store without changing shared configuration.</p>
            <Link to={useBaseUrl('/docs/runtime/context-and-stores')}>Slots and stores</Link>
          </article>
          <article className="kehrnel-card">
            <h2>One execution contract</h2>
            <p>API, CLI and MCP share authorization, strategy schemas, store setup checks and runtime dispatch.</p>
            <Link to={useBaseUrl('/docs/runtime/interfaces')}>Interface coverage</Link>
          </article>
          <article className="kehrnel-card">
            <h2>Licensing</h2>
            <p>Runtime code under Apache 2.0; strategy knowledge artifacts can be Creative Commons.</p>
            <Link to={useBaseUrl('/docs/vision/licensing')}>Licensing model</Link>
          </article>
        </section>
      </main>
    </Layout>
  );
}
