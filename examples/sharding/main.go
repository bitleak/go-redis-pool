package main

import (
	"context"
	"fmt"

	pool "github.com/bitleak/go-redis-pool/v3"
	"github.com/bitleak/go-redis-pool/v3/hashkit"
)

func main() {
	ctx := context.Background()
	p, err := pool.NewShard(&pool.ShardConfig{
		Shards: []*pool.HAConfig{
			// shard 1
			{
				Master: "127.0.0.1:6379",
				Slaves: []string{
					"127.0.0.1:6380",
					"127.0.0.1:6381",
				},
				Password:         "", // set master password
				ReadonlyPassword: "", // use password if not set
			},
			// shard 2
			{
				Master: "127.0.0.1:6382",
				Slaves: []string{
					"127.0.0.1:6383",
				},
				Password:         "", // set master password
				ReadonlyPassword: "", // use password if not set
			},
		},
		// better distribution
		DistributeType: pool.DistributeByModular,
		HashFn:         hashkit.Xxh3,
	})
	if err != nil {
		panic(err)
	}
	defer p.Close()

	p.Set(ctx, "foo", "bar", 0)
	fmt.Println(p.Get(ctx, "foo"))
}
