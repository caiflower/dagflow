import { memo } from 'react';
import { ControlEdge, DataEdge, MixedEdge } from './EdgeComponents';

export const edgeTypes = {
  control: memo(ControlEdge),
  data: memo(DataEdge),
  mixed: memo(MixedEdge),
};
