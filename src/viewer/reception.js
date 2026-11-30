"use strict";
const repeaterReception = {
    classify(r, now = Date.now()/1000) {
        const recent = sample => sample && sample.received_at <= now && now-sample.received_at < 86400;
        if (recent(r.direct_reception)) return 'direct';
        if (recent(r.relayed_reception)) return 'relayed';
        return 'unknown';
    },
    labels: {direct:'Heard directly',relayed:'Heard via repeaters',unknown:'Unknown / no recent evidence'},
    time(t) {return t ? new Date(t*1000).toLocaleString() : 'Unknown';},
    signal(r) {return r.direct_reception ? `${r.direct_reception.rssi_dbm} dBm / ${r.direct_reception.snr_quarters/4} dB` : 'Unknown';}
};
