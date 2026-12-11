import { memo } from 'react';
import { StartNode, EndNode, TaskNode, BranchNode } from './NodeComponents';

export const nodeTypes = {
  start: memo(StartNode),
  end: memo(EndNode),
  task: memo(TaskNode),
  branch: memo(BranchNode),
};
