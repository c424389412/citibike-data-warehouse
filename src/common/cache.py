def keep_cached(df, cached):
    df = df.persist()
    cached.append(df)
    return df
