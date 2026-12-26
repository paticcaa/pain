// Read-only snapshot at 12/26 10:30. Host counters include every cluster.
// Management connectivity and Yama membership are independent signals.
export const machines = [
  {id:'node01', ip:'10.0.0.11', cpu:31, memory:56, network:145, rx:70, days:36,
    disks:[{read:79,write:48,iops:1143,wait:0.4}, {read:23,write:18,iops:287,wait:0.8}]},
  {id:'node02', ip:'10.0.0.12', cpu:86, memory:94, network:481, rx:195, days:24,
    disks:[{read:241,write:187,iops:3852,wait:6.4}, {read:68,write:67,iops:945,wait:0.8}]},
  {id:'node03', ip:'10.0.0.13', disconnected:true},
  {id:'node04', ip:'10.0.0.14', cpu:3, memory:8, network:3, rx:2, days:5,
    disks:[{read:1,write:0,iops:9,wait:0.4}, {read:0,write:1,iops:7,wait:0.8}]}
];

const instances = [
  // Machine, cluster, instance, port, PID, CPU %, RSS GiB, members/leaders/drive slots.
  ['node01','east','yama-1', 8201,30251, 2, 1.4,6],
  ['node01','east','asura-1',8001,30324, 9, 9.2,3],
  ['node01','east','oni-1',  8101,30419,16,34.1,4],
  ['node02','east','asura-2',8001,30923,11,12.6,5],
  ['node02','east','oni-2',  8101,31047,48,46.3,4],
  ['node02','dev', 'yama-1', 8201,36881, 1, 1.3,2],
  ['node02','dev', 'asura-1',8002,36906, 5, 6.5,12],
  ['node02','dev', 'oni-1',  8102,36913,15,18.2,2],
  ['node03','east','asura-3',8001,null,null,null,4],
  ['node03','east','oni-3',  8101,null,null,null,4]
].map(([host,cluster,id,port,pid,cpu,rss,count]) => ({
  host, cluster, id, port, pid, cpu, rss, count, role:id.split('-')[0]
}));

const events = [
  ['east','node03','10:27:00','connectionLost'],
  ['east','node02','10:21:15','heartbeatRestored'],
  ['east','node02','10:21:09','heartbeatTimeout'],
  ['dev', 'node02','10:06:31','poolCreated'],
  ['east','node01','09:45:18','registered']
].map(([cluster,host,time,message]) => ({cluster,host,time,message}));

for (const machine of machines) {
  machine.instances = instances.filter(row => row.host === machine.id);
  machine.clusters = [...new Set(machine.instances.map(row => row.cluster))];
  machine.events = events.filter(row => row.host === machine.id);
  if (machine.disks) {
    machine.read = machine.disks.reduce((sum,disk) => sum + disk.read,0);
    machine.io = machine.disks.reduce((sum,disk) => sum + disk.write,machine.read);
  }
}

export const clusters = [
  {
    name:'east', pool:'streams', replicas:3, endpoint:'10.0.0.11:8201',
    throughput:[268,138], iops:[3260,1850], latency:[4.2,8.6],
    // Cluster-specific machine load and daily Oni usage in TiB.
    nodes:[
      {id:'node01', throughput:115, iops:2820, total:32, trend:[13.4,13.6,13.7,13.6,13.8,14.0,13.9,14.1]},
      {id:'node02', throughput:246, iops:1776, total:36, trend:[29.2,29.8,29.9,30.5,31.1,31.3,31.9,32.4]},
      {id:'node03', throughput:null, iops:null, total:32, trend:[12.6,12.7,12.8,12.8,13.1,13.0,13.2,13.3]}
    ]
  },
  {
    name:'dev', pool:'sandbox', replicas:1, endpoint:'10.0.0.12:8201',
    throughput:[46,21], iops:[610,287], latency:[1.2,2.1],
    nodes:[{id:'node02', throughput:67, iops:897, total:8, trend:[1.4,1.5,1.6,1.6,1.8,1.1,1.1,1.2]}]
  }
];

function usage(total, trend) {
  const used = trend.at(-1);
  return {total, trend, used, free:total-used, percent:100*used/total};
}

export function growth({trend,used}, days, free = false) {
  const delta = (used - trend.at(-1-days)) * (free ? -1 : 1);
  return (delta > 0 ? '+' : '') + delta.toFixed(1);
}

for (const cluster of clusters) {
  const {name, nodes} = cluster;
  cluster.instances = instances.filter(row => row.cluster === name);
  cluster.events = events.filter(row => row.cluster === name);
  cluster.machines = machines.filter(machine => machine.clusters.includes(name));
  cluster.disconnected = cluster.machines.find(machine => machine.disconnected);
  cluster.running = cluster.instances.filter(row => row.pid != null).length;
  cluster.members = cluster.instances.filter(row => row.role !== 'yama').length;
  for (const node of nodes) {
    Object.assign(node,usage(node.total,node.trend));
    const rows = cluster.instances.filter(row => row.host === node.id);
    node.roles = rows.map(({role}) => role[0].toUpperCase() + role.slice(1)).join(' · ');
    node.oni = rows.find(row => row.role === 'oni').id;
  }
  const sum = value => nodes.reduce((total,node) => total + value(node),0);
  cluster.storage = usage(sum(node => node.total), nodes[0].trend.map((_,i) => sum(node => node.trend[i])));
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
