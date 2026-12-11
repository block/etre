// Copyright 2026, Block, Inc.

package entity_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/square/etre"
	"github.com/square/etre/config"
	"github.com/square/etre/entity"
	"github.com/square/etre/query"
)

func TestFilterInvalidIDValueTypePanics(t *testing.T) {
	q, err := query.Translate("_id>1")
	require.NoError(t, err)
	assert.PanicsWithValue(t, "invalid _id value type: int", func() {
		entity.Filter(q)
	})
}

func TestStreamEntitiesInvalidIDOperatorReturnsValidationError(t *testing.T) {
	store := entity.NewStore(
		map[string]*mongo.Collection{entityType: nil},
		nil,
		config.EntityConfig{Types: []string{entityType}, BatchSize: 10},
	)

	cases := []struct {
		name   string
		query  string
		filter etre.QueryFilter
	}{
		{name: "greater than", query: "_id>1"},
		{name: "greater than or equal", query: "_id>=1"},
		{name: "less than", query: "_id<1"},
		{name: "less than or equal", query: "_id<=1"},
		{
			name:   "distinct greater than",
			query:  "_id>1",
			filter: etre.QueryFilter{ReturnLabels: []string{"y"}, Distinct: true},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q, err := query.Translate(tc.query)
			require.NoError(t, err)

			got, err := readStream(store.StreamEntities(context.Background(), entityType, q, tc.filter))
			assert.Nil(t, got)
			var verr entity.ValidationError
			require.ErrorAs(t, err, &verr)
			assert.Equal(t, "invalid-query", verr.Type)
			assert.Contains(t, verr.Error(), "invalid _id value type: int")
		})
	}
}

func TestWriteOperationsInvalidIDOperatorReturnValidationError(t *testing.T) {
	store := entity.NewStore(
		map[string]*mongo.Collection{entityType: nil},
		nil,
		config.EntityConfig{Types: []string{entityType}, BatchSize: 10},
	)
	q, err := query.Translate("_id>1")
	require.NoError(t, err)

	_, err = store.UpdateEntities(context.Background(), wo, q, etre.Entity{"y": "updated"})
	var verr entity.ValidationError
	require.ErrorAs(t, err, &verr)
	assert.Equal(t, "invalid-query", verr.Type)

	_, err = store.DeleteEntities(context.Background(), wo, q)
	require.ErrorAs(t, err, &verr)
	assert.Equal(t, "invalid-query", verr.Type)
}
