package column

import (
	"strings"
)

type SimpleAggregateFunction = ColumnWrapper

func initSimpleAggregateFunctionColumn(name string, t Type, sc *ServerContext) (*SimpleAggregateFunction, error) {
	base := strings.TrimSpace(strings.SplitN(t.params(), ",", 2)[1])
	if baseCol, err := Type(base).Column(name, sc); err == nil {
		return &ColumnWrapper{name: name, type_: t, baseCol: baseCol}, nil
	}
	return nil, &UnsupportedColumnTypeError{t: t}
}
