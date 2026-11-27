import type { Node, NodeProps } from '@xyflow/react'
import { memo } from 'react'
import type { JSX } from 'react'
import type { CanvasNodeData } from '../../types'
import NodeCard from './NodeCard'

function ServiceNodeComponent({ data }: NodeProps<Node<CanvasNodeData>>): JSX.Element {
  return <NodeCard data={data} />
}

export default memo(ServiceNodeComponent)
