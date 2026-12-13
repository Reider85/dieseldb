import type { PlanNode } from '../lib/api';

function PlanTreeNode({ node, depth }: { node: PlanNode; depth: number }) {
  return (
    <li className="plan-node">
      <div className="plan-node-line" style={{ marginLeft: depth * 18 }}>
        <span className="plan-type">{node.type}</span>
        <span className="plan-label">{node.label}</span>
        {node.cardinality !== undefined && (
          <span className="plan-metric">rows: {node.cardinality.toLocaleString()}</span>
        )}
        {node.cost !== undefined && (
          <span className="plan-metric">cost: {node.cost}</span>
        )}
      </div>
      {node.children.length > 0 && (
        <ul className="plan-children">
          {node.children.map((child, index) => (
            <PlanTreeNode key={index} node={child} depth={depth + 1} />
          ))}
        </ul>
      )}
    </li>
  );
}

export default function ExplainVisualizer({ tree }: { tree: PlanNode }) {
  return (
    <div className="explain-visualizer">
      <ul className="plan-tree">
        <PlanTreeNode node={tree} depth={0} />
      </ul>
    </div>
  );
}
