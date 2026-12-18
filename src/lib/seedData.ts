// Demo seed (v2). Each hub has its own pickup PIN (hub staff quote it to
// volunteers; the coordinator screen displays them). Shelters carry a
// per-itemType demands map with materialized remainingDemand (v2 §2), plus
// legacy neededBlankets/deliveredBlankets projections for BLANKET.
const demand = (needed: number, delivered = 0, inTransit = 0) => ({
  needed, inTransit, delivered, remainingDemand: needed - delivered - inTransit,
});
const demands = (blanket: number, jacket: number, thermal: number, _blanketDelivered = 0) => ({
  BLANKET: demand(blanket, 0),
  JACKET: demand(jacket),
  THERMAL_KIT: demand(thermal),
});

export function buildSeed() {
  const ts = '2026-12-17T17:00:00.000Z';
  const hubs = [
    { hubId: 'HUB-KOL-01', name: 'Esplanade Relief Hub', city: 'Kolkata', address: 'Esplanade, Kolkata', pickupPin: '4829', coordinatorPhone: '+91-33-4000-0001' },
    { hubId: 'HUB-KOL-02', name: 'Bowbazar Relief Hub', city: 'Kolkata', address: 'Bowbazar, Kolkata', pickupPin: '1937', coordinatorPhone: '+91-33-4000-0002' },
    { hubId: 'HUB-DEL-01', name: 'Connaught Place Relief Hub', city: 'Delhi', address: 'Connaught Place, New Delhi', pickupPin: '7264', coordinatorPhone: '+91-11-4000-0003' },
  ];
  const bundles = [
    // Race bundles: ready for tests/race_test.mjs + Demo Lab stampede (10 units, version 0)
    { hubId: 'HUB-KOL-01', bundleId: 'BND-RACE-01', itemType: 'BLANKET', sizeMix: null, totalQty: 10, availableQty: 10, version: 0, status: 'AVAILABLE', updatedAt: ts },
    { hubId: 'HUB-KOL-01', bundleId: 'BND-STAMPEDE-01', itemType: 'BLANKET', sizeMix: null, totalQty: 10, availableQty: 10, version: 0, status: 'AVAILABLE', updatedAt: ts },
    { hubId: 'HUB-KOL-01', bundleId: 'BND-20261217-01', itemType: 'BLANKET', sizeMix: null, totalQty: 50, availableQty: 50, version: 4, status: 'AVAILABLE', updatedAt: ts },
    { hubId: 'HUB-KOL-01', bundleId: 'BND-20261217-02', itemType: 'BLANKET', sizeMix: null, totalQty: 50, availableQty: 50, version: 2, status: 'AVAILABLE', updatedAt: ts },
    { hubId: 'HUB-KOL-01', bundleId: 'BND-JKT-01', itemType: 'JACKET', sizeMix: '10M / 15L / 5XL', totalQty: 30, availableQty: 30, version: 0, status: 'AVAILABLE', updatedAt: ts },
    { hubId: 'HUB-KOL-02', bundleId: 'BND-THM-01', itemType: 'THERMAL_KIT', sizeMix: null, totalQty: 20, availableQty: 20, version: 0, status: 'AVAILABLE', updatedAt: ts },
    { hubId: 'HUB-KOL-02', bundleId: 'BND-20261217-03', itemType: 'BLANKET', sizeMix: null, totalQty: 60, availableQty: 60, version: 1, status: 'AVAILABLE', updatedAt: ts },
    { hubId: 'HUB-DEL-01', bundleId: 'BND-20261217-04', itemType: 'BLANKET', sizeMix: null, totalQty: 80, availableQty: 80, version: 3, status: 'AVAILABLE', updatedAt: ts },
  ];
  const shelters = [
    { shelterId: 'SHL-HOWRAH-04', name: 'Howrah Station Night Shelter', address: 'Howrah Station, Howrah', urgency: 'CRITICAL', version: 0, demands: demands(35, 20, 10), coordinatorPhone: '+91-33-4000-0104', exposureZone: 'OPEN_AIR', lastDeliveredAt: null },
    { shelterId: 'SHL-SEALDAH-02', name: 'Sealdah Shelter Home', address: 'Sealdah, Kolkata', urgency: 'HIGH', version: 0, demands: demands(20, 15, 10, 5), coordinatorPhone: '+91-33-4000-0102', exposureZone: 'SEMI_COVERED', lastDeliveredAt: null },
    { shelterId: 'SHL-PARKCIRCUS-01', name: 'Park Circus Shelter', address: 'Park Circus, Kolkata', urgency: 'LOW', version: 0, demands: demands(15, 10, 5, 15), coordinatorPhone: '+91-33-4000-0101', exposureZone: 'INDOOR', lastDeliveredAt: null },
    { shelterId: 'SHL-ESPLANADE-01', name: 'Esplanade Shelter Home', address: 'Esplanade, Kolkata', urgency: 'MEDIUM', version: 0, demands: demands(25, 12, 8), coordinatorPhone: '+91-33-4000-0105', exposureZone: 'OPEN_AIR', lastDeliveredAt: null },
  ].map((s) => ({
    ...s,
    // legacy v1 projections, kept in sync by the stores
    neededBlankets: s.demands.BLANKET.needed,
    deliveredBlankets: s.demands.BLANKET.delivered,
  }));
  return { hubs, bundles, shelters };
}
