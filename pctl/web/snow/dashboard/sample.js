// Only counters without a telemetry source are simulated. Never synthesize
// machine identities, membership, process state or management targets.
export function sampleHost(ip) {
  const n = Number(ip.split('.').at(-1));
  return {
    cpu:20 + n*13%56, memory:40 + n*19%48, io:120 + n*17%256,
    network:80 + n*23%256, read:70 + n*11%50, rx:32 + n*7%40
  };
}

function usage(total, trend) {
  const used = trend.at(-1);
  return {total, trend, used, free:total-used, percent:100*used/total};
}

export function sampleMetrics(hosts) {
  const nodes = hosts.filter(h => h.oni).map(({id,oni},i) => ({
    id, oni, throughput:115 + i*37%127, iops:2900 - i*431%1800,
    ...usage(32,[14.2,14.6,14.8,14.8,15.1,15.0,15.2,15.3].map(v => v + i*4%12))
  }));
  const sum = key => nodes.reduce((total,node) => total + node[key],0);
  const split = total => [Math.round(total*.65),total-Math.round(total*.65)];
  return {
    nodes, throughput:split(sum('throughput')), iops:split(sum('iops')), latency:[4.2,8.6],
    storage:nodes.length && usage(sum('total'),nodes[0].trend.map((_,i) =>
      nodes.reduce((total,node) => total + node.trend[i],0)))
  };
}

export function growth({trend,used}, days) {
  const delta = used - trend.at(-1-days);
  return (delta > 0 ? '+' : '') + delta.toFixed(1);
}

// Fixed samples keep charts stable on navigation and end at the same snapshot as the counters.
export function series(value, hours, seed, steady = false) {
  return Array.from({length:49}, (_,i) => {
    if (i === 48) return value;
    const u = i/48;
    const wave = .075*Math.sin(i*.7+seed) + .04*Math.sin(i*1.93+seed/2) + .095*Math.cos(i*.29+seed);
    const load = hours === 1 ? .46+.15*u+.28*Math.exp(-((i-18)**2)/34)+.38/(1+Math.exp((34-i)/2))
      : hours === 24 ? .66+.24*Math.sin(u*8+seed*.35)+.22*Math.cos(u*4)+.42*Math.exp(-((i-46)**2)/8)
      : .65+.17*Math.cos(u*14*Math.PI-.5)+.08*Math.cos(u*6)+.12*u;
    return value * (steady ? .94+.06*u+wave*.16 : Math.max(.06,load+wave));
  });
}
