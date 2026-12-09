"use strict";
const repeaterReception = {
    nearby(r) {
        const samples = [r.direct_reception, r.relayed_reception]
            .filter(sample => sample && sample.hops <= 1);
        return samples.sort((a,b) => b.received_at-a.received_at)[0];
    },
    classify(r, now = Date.now()/1000) {
        const recent = sample => sample && sample.received_at <= now && now-sample.received_at < 86400;
        if (recent(this.nearby(r))) return 'direct';
        if (recent(r.relayed_reception)) return 'relayed';
        return 'unknown';
    },
    labels: {direct:'Direct / one hop',relayed:'Heard via repeaters',unknown:'Unknown / no recent evidence'},
    time(t) {return t ? new Date(t*1000).toLocaleString() : 'Unknown';},
    signal(r) {
        const sample = this.nearby(r);
        return sample ? `${sample.rssi_dbm} dBm / ${sample.snr_quarters/4} dB (${sample.hops} advert hops)` : 'Unknown';
    }
};
