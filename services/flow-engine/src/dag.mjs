import { getNodeSpec, validateParams } from './catalog.mjs';

export const GRAPH_SCHEMA_VERSION = 1;
export const MAX_NODES = 500;
export const MAX_EDGES = 2000;
const NODE_ID_RE = /^[A-Za-z][A-Za-z0-9_-]{0,63}$/;

/**
 * Validates a visual DAG (the JSON an @xyflow/react canvas serializes to).
 * Graph shape: { schemaVersion: 1, nodes: [{ id, type, params }], edges: [{ from, to }] }
 *
 * Returns { ok, errors, order }. `order` is a deterministic topological order
 * (Kahn's algorithm, ties broken by node id) and is only set when ok === true.
 */
export function validateGraph(graph) {
  const errors = [];
  const fail = () => ({ ok: false, errors, order: null });

  if (!graph || typeof graph !== 'object' || Array.isArray(graph)) {
    errors.push({ code: 'GRAPH_SHAPE', message: 'graph must be an object' });
    return fail();
  }
  if (graph.schemaVersion !== GRAPH_SCHEMA_VERSION) {
    errors.push({ code: 'GRAPH_SCHEMA_VERSION', message: `schemaVersion must be ${GRAPH_SCHEMA_VERSION}` });
  }
  if (!Array.isArray(graph.nodes) || graph.nodes.length === 0) {
    errors.push({ code: 'GRAPH_SHAPE', message: 'nodes must be a non-empty array' });
    return fail();
  }
  const edges = graph.edges ?? [];
  if (!Array.isArray(edges)) {
    errors.push({ code: 'GRAPH_SHAPE', message: 'edges must be an array' });
    return fail();
  }
  if (graph.nodes.length > MAX_NODES) errors.push({ code: 'GRAPH_TOO_LARGE', message: `more than ${MAX_NODES} nodes` });
  if (edges.length > MAX_EDGES) errors.push({ code: 'GRAPH_TOO_LARGE', message: `more than ${MAX_EDGES} edges` });
  if (errors.some((e) => e.code === 'GRAPH_TOO_LARGE')) return fail();

  const nodes = new Map();
  for (const node of graph.nodes) {
    if (!node || typeof node !== 'object' || typeof node.id !== 'string' || !NODE_ID_RE.test(node.id)) {
      errors.push({ code: 'NODE_ID_INVALID', message: `invalid node id ${JSON.stringify(node?.id)}` });
      continue;
    }
    if (nodes.has(node.id)) {
      errors.push({ code: 'NODE_ID_DUPLICATE', nodeId: node.id, message: `duplicate node id ${node.id}` });
      continue;
    }
    nodes.set(node.id, node);
    for (const e of validateParams(node.type, node.params)) errors.push({ ...e, nodeId: node.id });
  }

  const outgoing = new Map([...nodes.keys()].map((k) => [k, []]));
  const indegree = new Map([...nodes.keys()].map((k) => [k, 0]));
  const seenEdges = new Set();
  for (const edge of edges) {
    const from = edge?.from;
    const to = edge?.to;
    if (!nodes.has(from) || !nodes.has(to)) {
      errors.push({ code: 'EDGE_DANGLING', message: `edge ${JSON.stringify(from)} -> ${JSON.stringify(to)} references unknown node` });
      continue;
    }
    const key = `${from}\u0000${to}`;
    if (seenEdges.has(key)) {
      errors.push({ code: 'EDGE_DUPLICATE', message: `duplicate edge ${from} -> ${to}` });
      continue;
    }
    seenEdges.add(key);
    outgoing.get(from).push(to);
    indegree.set(to, indegree.get(to) + 1);
  }

  const triggers = [...nodes.values()].filter((n) => getNodeSpec(n.type)?.kind === 'trigger');
  if (triggers.length === 0) errors.push({ code: 'TRIGGER_MISSING', message: 'graph needs at least one trigger node' });
  for (const t of triggers) {
    if (indegree.get(t.id) > 0) errors.push({ code: 'TRIGGER_HAS_INPUT', nodeId: t.id, message: `trigger ${t.id} cannot have incoming edges` });
  }

  // Kahn's algorithm with a sorted ready-set for determinism.
  const remaining = new Map(indegree);
  const ready = [...remaining].filter(([, d]) => d === 0).map(([k]) => k).sort();
  const order = [];
  while (ready.length > 0) {
    const id = ready.shift();
    order.push(id);
    for (const next of outgoing.get(id)) {
      remaining.set(next, remaining.get(next) - 1);
      if (remaining.get(next) === 0) {
        ready.push(next);
        ready.sort();
      }
    }
  }
  if (order.length !== nodes.size) {
    const cycle = findCycle(outgoing, new Set(order));
    errors.push({ code: 'GRAPH_CYCLE', cycle, message: `cycle detected: ${cycle.join(' -> ')}` });
  } else {
    // Every action must be reachable from some trigger (no orphan islands).
    const reachable = new Set();
    const stack = triggers.map((t) => t.id);
    while (stack.length) {
      const id = stack.pop();
      if (reachable.has(id)) continue;
      reachable.add(id);
      stack.push(...outgoing.get(id));
    }
    for (const id of nodes.keys()) {
      if (!reachable.has(id)) errors.push({ code: 'NODE_UNREACHABLE', nodeId: id, message: `node ${id} is not reachable from a trigger` });
    }
  }

  return errors.length === 0 ? { ok: true, errors, order } : fail();
}

/** DFS over nodes not emitted by Kahn; returns one concrete cycle path [a, b, ..., a]. */
function findCycle(outgoing, done) {
  const state = new Map(); // 1 = on stack, 2 = finished
  const path = [];
  const start = [...outgoing.keys()].filter((k) => !done.has(k)).sort();
  const visit = (id) => {
    state.set(id, 1);
    path.push(id);
    for (const next of outgoing.get(id)) {
      if (done.has(next)) continue;
      if (state.get(next) === 1) return [...path.slice(path.indexOf(next)), next];
      if (!state.has(next)) {
        const found = visit(next);
        if (found) return found;
      }
    }
    state.set(id, 2);
    path.pop();
    return null;
  };
  for (const id of start) {
    if (!state.has(id)) {
      const found = visit(id);
      if (found) return found;
    }
  }
  return [];
}
