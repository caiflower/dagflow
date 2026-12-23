import { useEffect } from 'react';
import { toast } from '../store/toastStore';
import { ApiError } from '../api/client';
import { Plug, Globe, Radio, RadioTower, Settings, Code2 } from 'lucide-react';
import { useProtocolStore } from '../store';
import Badge from '../components/ui/Badge';
import PageHeader from '../components/layout/PageHeader';
import { translate, useI18n, useI18nStore } from '../i18n';
import { getProtocolDescription, getProtocolFieldLabel } from '../i18n/protocol';

const protocolIcons: Record<string, React.ComponentType<{ size?: number; style?: React.CSSProperties }>> = {
  http: Globe,
  grpc: Radio,
  remoteFunc: RadioTower,
  script: Code2,
};

export default function ProtocolPage() {
  const { protocols, loadProtocols } = useProtocolStore();
  const { locale, t } = useI18n();

  useEffect(() => {
    loadProtocols().catch((e) => {
      const msg = e instanceof ApiError ? e.message : translate(useI18nStore.getState().locale, 'protocols.loadFailed');
      toast.error(msg);
    });
  }, [loadProtocols]);

  return (
    <div className="max-w-[1440px] mx-auto px-6 sm:px-8 py-7">
      <div className="mb-6">
        <PageHeader
          title={t('protocols.title')}
          description={t('protocols.description')}
          bottomBorder
        />
      </div>

      {/* Protocol Cards Grid */}
      <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-5">
        {protocols.map((p) => {
          const Icon = protocolIcons[p.name] || Settings;
          const supportsAsync = p.config_schema.fields.some((f) => f.name === 'execMode');
          return (
            <div key={p.name} className="surface-card p-5">
              <div className="flex items-start justify-between gap-2 mb-3">
                <div className="flex items-center gap-3">
                  <div
                    className="p-2 rounded-[var(--radius-md)]"
                    style={{ background: 'var(--accent-subtle)' }}
                  >
                    <Icon size={18} style={{ color: 'var(--accent-primary)' }} />
                  </div>
                  <div>
                    <h3 className="font-semibold" style={{ color: 'var(--text-primary)' }}>
                      {p.display_name}
                    </h3>
                    <span className="text-xs font-mono" style={{ color: 'var(--text-muted)' }}>{p.name}</span>
                  </div>
                </div>
                {supportsAsync && <Badge variant="purple">{t('protocols.supportsAsync')}</Badge>}
              </div>
              <p className="text-sm mb-4" style={{ color: 'var(--text-secondary)' }}>
                {getProtocolDescription(locale, p.name, p.description)}
              </p>
              <div>
                <span className="text-xs font-medium" style={{ color: 'var(--text-muted)' }}>
                  {t('protocols.configFields')}
                </span>
                <div className="flex flex-wrap gap-1.5 mt-2">
                  {p.config_schema.fields.map((f) => (
                    <Badge key={f.name} variant={f.required ? 'subtle' : 'default'}>
                      {getProtocolFieldLabel(locale, p.name, f.name, f.label)}
                      <span className="opacity-65">({f.type})</span>
                    </Badge>
                  ))}
                </div>
              </div>
            </div>
          );
        })}
        {protocols.length === 0 && (
          <div className="col-span-full surface-card text-center py-16">
            <Plug size={36} className="mx-auto mb-3" style={{ color: 'var(--text-muted)' }} />
            <p className="text-sm" style={{ color: 'var(--text-muted)' }}>{t('protocols.empty')}</p>
          </div>
        )}
      </div>
    </div>
  );
}
